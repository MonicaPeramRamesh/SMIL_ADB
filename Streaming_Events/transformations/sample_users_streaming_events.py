# =============================================================================
# Streaming Media Intelligence Lakehouse
# Pipeline     : dlt_streaming_events
# Catalog      : smil_dev_catalog
# Schemas      : smil_bronze_schema      →  streaming_events_bronze
#                smil_quarantine_schema  →  streaming_events_quarantine
#                smil_silver_schema      →  streaming_events_silver
#                smil_gold_schema        →  session_summary
# Source       : Kafka — Confluent Cloud
#                topic: smil.streaming.events
#                Avro serialized — Schema Registry deserializes on read
# Frequency    : Continuous — always running, 24/7
#
# ─────────────────────────────────────────────────────────────────────────────
# DESIGN DECISIONS
# ─────────────────────────────────────────────────────────────────────────────
#
# BRONZE
#   Reads Avro binary from Kafka — continuous streaming
#   Deserializes → single struct column "event" — no flattening
#   Audit: kafka_partition, kafka_offset, kafka_timestamp,
#          processing_timestamp, processing_date (partition key)
#   No transformations — raw as received
#   Append only
#
# QUARANTINE
#   ~get_valid_condition() → _rejection_reason
#   Append only — raw Bronze values preserved
#   No _quarantine_timestamp — consistent with other pipelines
#
# SILVER
#   Flattens event struct → individual typed columns
#   session_date from session_start_ms — NOT event_timestamp_ms
#     User starts 24th 11:45pm, ends 25th 12:30am → session_date = 24th
#     All events in session carry same session_date
#   dropDuplicates(["event_id"]) — Kafka at-least-once retries
#   watch_pct — capped at 100 (rewatch_flag captures excess)
#   Derives: is_completed, rewatch_flag, processing_lag_bucket
#   CDF ON — Gold apply_changes reads only changed rows
#   Partitioned by session_date
#   Append only — events are immutable
#
# GOLD — session_summary
#   apply_changes SCD1 directly on Silver
#   keys               = [session_id]
#   sequence_by        = event_timestamp_ms — latest event always wins
#   ignore_null_updates = True
#     PAUSE sends quality_level=null, duration_watched=null
#     SEEK  sends duration_watched=null
#     Without ignore_null_updates → null overwrites good HB values
#     With ignore_null_updates → null fields skipped, good values kept
#   No aggregation — SDK sends cumulative values on device
#     seek_count, buffering_count, buffering_duration_ms grow with each event
#     Latest STOP event carries correct final totals
#   Partitioned by session_date
#
#   WHY NO AGGREGATION:
#     backward_seeks, forward_seeks, error_count need COUNT across events
#     These are available in Silver for downstream analysis
#     Gold serves 4 downstream pipelines — none need these counts from Gold
#     Keeping Gold simple = no complete mode, no staging table, no complexity
#
#   Silver = full event history (seek direction, error codes, all preserved)
#   Gold   = clean session summary (business ready, low latency, production grade)
#
# DOWNSTREAM PIPELINES (all read session_summary Gold):
#   Churn detection      → GROUP BY user_id, week(session_date)
#   Content popularity   → GROUP BY content_id, session_date
#   Subscription revenue → JOIN user_profile + content_partner
#   KPI aggregation      → GROUP BY session_date
#
# For seek/error detail → query streaming_events_silver directly
#
# ─────────────────────────────────────────────────────────────────────────────
# MANDATORY FIELDS
# ─────────────────────────────────────────────────────────────────────────────
#   event_id, user_id, content_id, session_id, event_type,
#   session_start_ms, event_timestamp_ms
# =============================================================================

import dlt
import requests
from pyspark.sql.functions import (
    col, expr, trim, upper, when, lit,
    to_timestamp, from_utc_timestamp, current_timestamp,
    round as spark_round,
)
from pyspark.sql.types import (
    BooleanType, DecimalType,
)


# =============================================================================
# CONFIG
# =============================================================================

CATALOG           = "smil_dev_catalog"
BRONZE_SCHEMA     = "smil_bronze_schema"
QUARANTINE_SCHEMA = "smil_quarantine_schema"
SILVER_SCHEMA     = "smil_silver_schema"
GOLD_SCHEMA       = "smil_gold_schema"

TZ    = "Europe/London"    # BST/GMT — matches all other pipelines
TOPIC = "smil.streaming.events"

# ── Kafka credentials — smil-consumer-sa ─────────────────────────────────────
BOOTSTRAP  = dbutils.secrets.get(scope="smil-scope", key="kafka-bootstrap-server")
API_KEY    = dbutils.secrets.get(scope="smil-scope", key="kafka-consumer-api-key")
API_SECRET = dbutils.secrets.get(scope="smil-scope", key="kafka-consumer-api-secret")

# ── Schema Registry credentials — smil-schema-sa ─────────────────────────────
SR_URL        = dbutils.secrets.get(scope="smil-scope", key="sr-url")
SR_API_KEY    = dbutils.secrets.get(scope="smil-scope", key="sr-api-key")
SR_API_SECRET = dbutils.secrets.get(scope="smil-scope", key="sr-api-secret")

# ── Kafka consumer options ────────────────────────────────────────────────────
KAFKA_OPTIONS = {
    "kafka.bootstrap.servers"        : BOOTSTRAP,
    "subscribe"                      : TOPIC,
    "kafka.security.protocol"        : "SASL_SSL",
    "kafka.sasl.mechanism"           : "PLAIN",
    "kafka.sasl.jaas.config"         : (
        'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required '
        f'username="{API_KEY}" '
        f'password="{API_SECRET}";'
    ),
    "startingOffsets"                : "latest",
    "failOnDataLoss"                 : "false",
}


# =============================================================================
# CONSTANTS
# =============================================================================

VALID_EVENT_TYPES = ["PLAY", "PAUSE", "SEEK", "HEARTBEAT", "STOP", "ERROR"]

# Timestamp sanity bounds
MIN_VALID_TS_MS = 1_000_000_000_000   # 2001-09-09 — reject 1970 epoch errors
MAX_VALID_TS_MS = 2_000_000_000_000   # 2033-05-18 — reject far future


# =============================================================================
# SCHEMA REGISTRY — fetch Avro schema at pipeline startup
# from_avro requires actual schema JSON string — not subject name
# =============================================================================

def get_avro_schema(sr_url, topic, sr_api_key, sr_api_secret):
    subject  = f"{topic}-value"
    url      = f"{sr_url}/subjects/{subject}/versions/latest"
    response = requests.get(url, auth=(sr_api_key, sr_api_secret))
    response.raise_for_status()
    return response.json()["schema"]

AVRO_SCHEMA_STR = get_avro_schema(SR_URL, TOPIC, SR_API_KEY, SR_API_SECRET)
print(f"Schema fetched for subject: {TOPIC}-value")


# =============================================================================
# VALID CONDITION  —  defined ONCE
#
# Bronze → quarantine  uses ~get_valid_condition()
# Bronze → silver      uses  get_valid_condition() via @dlt.expect_or_drop
# Checks on event.* struct fields
# =============================================================================

def get_valid_condition():
    return (
        # ── event_id — mandatory ──────────────────────────────────────────────
        col("event.event_id").isNotNull()
        & (trim(col("event.event_id"))             != "")

        # ── user_id — mandatory ───────────────────────────────────────────────
        & col("event.user_id").isNotNull()
        & (trim(col("event.user_id"))              != "")

        # ── content_id — mandatory ────────────────────────────────────────────
        & col("event.content_id").isNotNull()
        & (trim(col("event.content_id"))           != "")

        # ── session_id — mandatory ────────────────────────────────────────────
        & col("event.session_id").isNotNull()
        & (trim(col("event.session_id"))           != "")

        # ── event_type — mandatory + valid value ──────────────────────────────
        & col("event.event_type").isNotNull()
        & (trim(col("event.event_type"))           != "")
        & upper(trim(col("event.event_type"))).isin(
            [e.upper() for e in VALID_EVENT_TYPES]
        )

        # ── session_start_ms — mandatory + valid range ────────────────────────
        & col("event.session_start_ms").isNotNull()
        & (col("event.session_start_ms")           >= MIN_VALID_TS_MS)
        & (col("event.session_start_ms")           <= MAX_VALID_TS_MS)

        # ── event_timestamp_ms — mandatory + valid range ──────────────────────
        & col("event.event_timestamp_ms").isNotNull()
        & (col("event.event_timestamp_ms")         >= MIN_VALID_TS_MS)
        & (col("event.event_timestamp_ms")         <= MAX_VALID_TS_MS)
    )


# =============================================================================
# REJECTION REASON  —  mirrors get_valid_condition() check-by-check
# Order matters — first failing check wins
# =============================================================================

def get_rejection_reason():
    return (
        when(col("event").isNull(),
            "UNPARSEABLE_AVRO")

        .when(
            col("event.event_id").isNull()
            | (trim(col("event.event_id")) == ""),
            "MISSING_EVENT_ID")

        .when(
            col("event.user_id").isNull()
            | (trim(col("event.user_id")) == ""),
            "MISSING_USER_ID")

        .when(
            col("event.content_id").isNull()
            | (trim(col("event.content_id")) == ""),
            "MISSING_CONTENT_ID")

        .when(
            col("event.session_id").isNull()
            | (trim(col("event.session_id")) == ""),
            "MISSING_SESSION_ID")

        .when(
            col("event.event_type").isNull()
            | (trim(col("event.event_type")) == ""),
            "MISSING_EVENT_TYPE")

        .when(
            ~upper(trim(col("event.event_type"))).isin(
                [e.upper() for e in VALID_EVENT_TYPES]
            ),
            "INVALID_EVENT_TYPE")

        .when(
            col("event.session_start_ms").isNull(),
            "MISSING_SESSION_START")

        .when(
            (col("event.session_start_ms") < MIN_VALID_TS_MS)
            | (col("event.session_start_ms") > MAX_VALID_TS_MS),
            "INVALID_SESSION_START_TIMESTAMP")

        .when(
            col("event.event_timestamp_ms").isNull(),
            "MISSING_EVENT_TIMESTAMP")

        .when(
            col("event.event_timestamp_ms") > MAX_VALID_TS_MS,
            "FUTURE_TIMESTAMP")

        .when(
            col("event.event_timestamp_ms") < MIN_VALID_TS_MS,
            "STALE_TIMESTAMP")

        .otherwise("UNKNOWN")
    )


# =============================================================================
# BRONZE  —  smil_dev_catalog.smil_bronze_schema.streaming_events_bronze
#
# Raw ingestion — no transforms, no flattening
# Avro deserialized into single struct column "event"
# Continuous streaming — always running
# =============================================================================

@dlt.table(
    name    = f"`{CATALOG}`.`{BRONZE_SCHEMA}`.streaming_events_bronze",
    comment = (
        "Raw streaming events from Kafka. "
        "Avro deserialized into struct column event — no flattening, no transforms. "
        "Silver flattens and types. "
        "Audit: kafka_partition, kafka_offset, kafka_timestamp, "
        "processing_timestamp, processing_date."
    ),
    table_properties = {
        "delta.autoOptimize.optimizeWrite"   : "true",
        "delta.autoOptimize.autoCompact"     : "true",
        "delta.deletedFileRetentionDuration" : "interval 7 days",
        "quality"                            : "bronze",
    },
    partition_cols = ["processing_date"],
)
def streaming_events_bronze():
    raw_df = (
        spark.readStream
            .format("kafka")
            .options(**KAFKA_OPTIONS)
            .load()
    )
    return (
        raw_df.select(
            # Confluent Avro has 5-byte magic header — strip before deserializing
            # from_avro requires actual schema JSON string fetched at startup
            expr(
                f"from_avro(substring(value, 6, length(value) - 5), '{AVRO_SCHEMA_STR}')"
            ).alias("event"),
            col("partition") .alias("kafka_partition"),
            col("offset")    .alias("kafka_offset"),
            col("timestamp") .alias("kafka_timestamp"),
            from_utc_timestamp(current_timestamp(), TZ)
                             .alias("processing_timestamp"),
            from_utc_timestamp(current_timestamp(), TZ)
                .cast("date").alias("processing_date"),
        )
    )


# =============================================================================
# QUARANTINE  —  smil_dev_catalog.smil_quarantine_schema.streaming_events_quarantine
#
# Exact inverse of valid condition
# Raw Bronze values preserved — one rejection reason per row
# No _quarantine_timestamp — consistent with other pipelines
# =============================================================================

@dlt.table(
    name    = f"`{CATALOG}`.`{QUARANTINE_SCHEMA}`.streaming_events_quarantine",
    comment = (
        "Rejected streaming events. One rejection reason per row. "
        "Raw values preserved. Used for SDK bug detection."
    ),
    table_properties = {
        "delta.autoOptimize.optimizeWrite"   : "true",
        "delta.autoOptimize.autoCompact"     : "true",
        "delta.deletedFileRetentionDuration" : "interval 7 days",
        "quality"                            : "bronze",
    },
)
def streaming_events_quarantine():
    return (
        dlt.read_stream(
            f"`{CATALOG}`.`{BRONZE_SCHEMA}`.streaming_events_bronze"
        )
        .filter(
            col("event").isNull()
            | ~get_valid_condition()
        )
        .withColumn("_rejection_reason", get_rejection_reason())
    )


# =============================================================================
# SILVER  —  smil_dev_catalog.smil_silver_schema.streaming_events_silver
#
# Flattens event struct → individual typed columns
# session_date from session_start_ms — session belongs to start date
# dropDuplicates on event_id — Kafka at-least-once retries
# CDF ON — Gold apply_changes reads only new rows
# Partitioned by session_date
# Append only — events are immutable
# =============================================================================

@dlt.table(
    name    = f"`{CATALOG}`.`{SILVER_SCHEMA}`.streaming_events_silver",
    comment = (
        "Clean streaming events. Flat, typed, enriched. "
        "One row per event — full event history preserved. "
        "session_date from session_start_ms — session belongs to start date. "
        "Deduped on event_id. CDF ON."
    ),
    table_properties = {
        "delta.autoOptimize.optimizeWrite"   : "true",
        "delta.autoOptimize.autoCompact"     : "true",
        "delta.deletedFileRetentionDuration" : "interval 7 days",
        "delta.enableChangeDataFeed"         : "true",
        "quality"                            : "silver",
    },
    partition_cols = ["session_date"],
)
@dlt.expect_or_drop("valid_event_id",
    "event_id IS NOT NULL AND trim(event_id) != ''")
@dlt.expect_or_drop("valid_user_id",
    "user_id IS NOT NULL AND trim(user_id) != ''")
@dlt.expect_or_drop("valid_content_id",
    "content_id IS NOT NULL AND trim(content_id) != ''")
@dlt.expect_or_drop("valid_session_id",
    "session_id IS NOT NULL AND trim(session_id) != ''")
@dlt.expect_or_drop("valid_event_type",
    f"event_type IN {tuple(VALID_EVENT_TYPES)}")
def streaming_events_silver():

    df = dlt.read_stream(
        f"`{CATALOG}`.`{BRONZE_SCHEMA}`.streaming_events_bronze"
    ).filter(
        col("event").isNotNull()
        & get_valid_condition()
    )

    # ── 1. Flatten event struct → individual columns ──────────────────────────
    df = df.select(
        col("event.event_id")                .alias("event_id"),
        col("event.user_id")                 .alias("user_id"),
        col("event.content_id")              .alias("content_id"),
        col("event.session_id")              .alias("session_id"),
        col("event.event_type")              .alias("event_type"),
        col("event.session_start_ms")        .alias("session_start_ms"),
        col("event.event_timestamp_ms")      .alias("event_timestamp_ms"),
        col("event.position_seconds")        .alias("position_seconds"),
        col("event.content_duration_seconds").alias("content_duration_seconds"),
        col("event.duration_watched_seconds").alias("duration_watched_seconds"),
        col("event.seek_count")              .alias("seek_count"),
        col("event.seek_from_seconds")       .alias("seek_from_seconds"),
        col("event.seek_direction")          .alias("seek_direction"),
        col("event.buffering_count")         .alias("buffering_count"),
        col("event.buffering_duration_ms")   .alias("buffering_duration_ms"),
        col("event.device_type")             .alias("device_type"),
        col("event.os_name")                 .alias("os_name"),
        col("event.quality_level")           .alias("quality_level"),
        col("event.country")                 .alias("country"),
        col("event.error_code")              .alias("error_code"),
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
        "processing_timestamp",
        "processing_date",
    )

    # ── 2. event_timestamp → TimestampType (BST/GMT) ──────────────────────────
    df = df.withColumn("event_timestamp",
        from_utc_timestamp(
            to_timestamp(col("event_timestamp_ms") / 1000), TZ
        )
    )

    # ── 3. session_start → TimestampType (BST/GMT) ────────────────────────────
    df = df.withColumn("session_start",
        from_utc_timestamp(
            to_timestamp(col("session_start_ms") / 1000), TZ
        )
    )

    # ── 4. session_date — from session_start_ms NOT event_timestamp_ms ────────
    # Session belongs to the day it STARTED
    # All events in session carry same session_date regardless of end time
    df = df.withColumn("session_date",
        from_utc_timestamp(
            to_timestamp(col("session_start_ms") / 1000), TZ
        ).cast("date")
    )

    # ── 5. processing_lag_bucket ──────────────────────────────────────────────
    # kafka_timestamp - event_timestamp = producer lag
    # REALTIME < 5s / LATE < 1hr / VERY_LATE = offline reconnect / test data
    df = df.withColumn("processing_lag_bucket",
        when(
            (col("kafka_timestamp").cast("long") * 1000
             - col("event_timestamp_ms")) < 5000,       "REALTIME")
        .when(
            (col("kafka_timestamp").cast("long") * 1000
             - col("event_timestamp_ms")) < 3600000,    "LATE")
        .otherwise("VERY_LATE")
    )

    # ── 6. event_type — uppercase trim ───────────────────────────────────────
    df = df.withColumn("event_type",
        upper(trim(col("event_type"))))

    # ── 7. seek_direction — uppercase, null on non-SEEK events ───────────────
    df = df.withColumn("seek_direction",
        when(col("event_type") == "SEEK",
            upper(trim(col("seek_direction")))
        ).otherwise(None)
    )

    # ── 8. quality_level — normalise SD/HD/4K ────────────────────────────────
    df = df.withColumn("quality_level",
        when(upper(trim(col("quality_level"))).isin("4K", "UHD", "2160P"), "4K")
        .when(upper(trim(col("quality_level"))).isin("HD", "1080P", "720P"), "HD")
        .when(upper(trim(col("quality_level"))).isin("SD", "480P", "360P"),  "SD")
        .otherwise(col("quality_level"))
    )

    # ── 9. device_type — normalise casing ────────────────────────────────────
    df = df.withColumn("device_type",
        when(upper(trim(col("device_type"))).isin(
            "SMARTTV", "SMART_TV", "TV"),  "SmartTV")
        .when(upper(trim(col("device_type"))).isin(
            "MOBILE", "PHONE"),            "Mobile")
        .when(upper(trim(col("device_type"))).isin(
            "TABLET", "IPAD"),             "Tablet")
        .when(upper(trim(col("device_type"))) == "WEB", "Web")
        .otherwise(col("device_type"))
    )

    # ── 10. os_name — normalise casing ───────────────────────────────────────
    df = df.withColumn("os_name",
        when(upper(trim(col("os_name"))) == "TIZEN",   "Tizen")
        .when(upper(trim(col("os_name"))) == "WEBOS",  "WebOS")
        .when(upper(trim(col("os_name"))).isin(
            "ANDROID", "ANDROID_TV"),                  "Android")
        .when(upper(trim(col("os_name"))).isin(
            "IOS", "IPHONE_OS"),                       "iOS")
        .otherwise(col("os_name"))
    )

    # ── 11. country — uppercase trim, null → UNKNOWN ─────────────────────────
    df = df.withColumn("country",
        when(
            col("country").isNotNull()
            & (trim(col("country")) != ""),
            upper(trim(col("country")))
        ).otherwise(lit("UNKNOWN"))
    )

    # ── 12. watch_pct — duration_watched / content_duration × 100 ────────────
    # Capped at 100 — rewatch_flag captures the excess separately
    df = df.withColumn("watch_pct",
        when(
            col("content_duration_seconds").isNotNull()
            & (col("content_duration_seconds") > 0)
            & col("duration_watched_seconds").isNotNull(),
            spark_round(
                when(
                    col("duration_watched_seconds")
                    > col("content_duration_seconds"),
                    lit(100.00)
                ).otherwise(
                    col("duration_watched_seconds").cast(DecimalType(10, 2))
                    / col("content_duration_seconds").cast(DecimalType(10, 2))
                    * 100
                ), 2
            )
        ).otherwise(None)
    )

    # ── 13. is_completed — STOP received OR watch_pct >= 90 ──────────────────
    df = df.withColumn("is_completed",
        (
            (col("watch_pct").isNotNull() & (col("watch_pct") == 100))
            | (
                col("position_seconds").isNotNull()
                & col("content_duration_seconds").isNotNull()
                & (col("content_duration_seconds") > 0)
                & (col("position_seconds") >= col("content_duration_seconds"))
            )
        ).cast(BooleanType())
    )

    # ── 14. rewatch_flag — duration_watched > content_duration ───────────────
    # User rewatched sections — strong engagement signal
    # watch_pct is capped at 100 — rewatch_flag captures the rewatch signal
    df = df.withColumn("rewatch_flag",
        when(
            col("duration_watched_seconds").isNotNull()
            & col("content_duration_seconds").isNotNull()
            & (col("duration_watched_seconds") > col("content_duration_seconds")),
            True
        ).otherwise(False).cast(BooleanType())
    )

    # ── 15. session_end — only set on STOP events, null otherwise
    # STOP fires   → session_end = event_timestamp  ← actual session end ✅
    # All others   → session_end = null
    # App crash (no STOP) → session_end stays null in Gold ✅
    # ignore_null_updates = True ensures null from non-STOP events
    # never overwrites a previously set session_end
    df = df.withColumn("session_end",
        when(col("event_type") == "STOP",
            col("event_timestamp")
        ).otherwise(None)
    )

    # ── 16. dropDuplicates on event_id — Kafka at-least-once ─────────────────
    df = df.dropDuplicates(["event_id"])

    # ── 17. Final select ──────────────────────────────────────────────────────
    return df.select(
        # IDENTITY
        "event_id",
        "user_id",
        "content_id",
        "session_id",
        "event_type",
        # TIMESTAMPS
        "session_start_ms",
        "event_timestamp_ms",
        "event_timestamp",
        "session_start",
        "session_end",         # latest event_timestamp — STOP = final session end
        "session_date",        # partition key — from session_start_ms
        # PLAYBACK — cumulative values carried by every event
        "position_seconds",
        "content_duration_seconds",
        "duration_watched_seconds",
        "watch_pct",
        "is_completed",
        "rewatch_flag",
        # ENGAGEMENT — cumulative
        "seek_count",
        "seek_from_seconds",   # per-event seek detail — available for analysis
        "seek_direction",      # per-event seek detail — available for analysis
        # QUALITY — cumulative
        "buffering_count",
        "buffering_duration_ms",
        "quality_level",
        # DEVICE
        "device_type",
        "os_name",
        "country",
        # ERROR
        "error_code",          # per-event error detail — available for analysis
        # DERIVED
        "processing_lag_bucket",
        # AUDIT
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
        "processing_timestamp",
        "processing_date",
    )


# =============================================================================
# GOLD  —  smil_dev_catalog.smil_gold_schema.session_summary
#
# apply_changes SCD1 directly on Silver — no aggregation, no complete mode
# keys               = [session_id]
# sequence_by        = event_timestamp_ms — latest event always wins
# ignore_null_updates = True
#   PAUSE sends quality_level=null, duration_watched=null
#   SEEK  sends duration_watched=null, quality_level=null
#   Without ignore_null_updates → null overwrites previous good values
#   With ignore_null_updates → null fields skipped, good values preserved
#
# HOW Gold builds — Mirai session:
#   PLAY     → row inserted   duration=0,    seek=0,  buf=0
#   HB 10:20 → row updated    duration=300,  seek=0,  buf=0
#   PAUSE    → null duration  → IGNORED      seek=0   position=1802 updated
#   PLAY     → row updated    duration=1802, seek=0
#   SEEK     → null duration  → IGNORED      seek=1   position=2100 updated
#   HB 00:40 → row updated    duration=5646, buf=1,   buf_ms=52000
#   STOP     → row finalised  duration=11290 is_completed=true
#
# SDK sends cumulative values — no aggregation needed:
#   seek_count grows with each seek
#   buffering_count grows with each buffer
#   buffering_duration_ms grows with each buffer
#   duration_watched_seconds grows with each heartbeat
#
# Fields excluded from Gold (in Silver for detail analysis):
#   seek_from_seconds, seek_direction → per-event, meaningless at session level
#   error_code → last error only, misleading (Silver has all error events)
#   event_id, event_type → per-event, not session level
#   All audit columns → Silver only
#
# Partitioned by session_date — downstream always filters by date
# =============================================================================

dlt.create_streaming_table(
    name    = f"`{CATALOG}`.`{GOLD_SCHEMA}`.session_summary",
    comment = (
        "Session summary. SCD Type 1. One row per session. "
        "Latest event state wins via sequence_by = event_timestamp_ms. "
        "ignore_null_updates preserves good values on PAUSE/SEEK null fields. "
        "SDK cumulative values — no aggregation needed. "
        "Serves: churn detection, content popularity, "
        "subscription revenue, KPI aggregation. "
        "Silver preserves full event history for detail analysis."
    ),
    table_properties = {
        "delta.autoOptimize.optimizeWrite"   : "true",
        "delta.autoOptimize.autoCompact"     : "true",
        "delta.deletedFileRetentionDuration" : "interval 7 days",
        "delta.tuneFileSizesForRewrites"     : "true",
        "quality"                            : "gold",
    },
    partition_cols = ["session_date"],
)

dlt.apply_changes(
    target              = f"`{CATALOG}`.`{GOLD_SCHEMA}`.session_summary",
    source              = f"`{CATALOG}`.`{SILVER_SCHEMA}`.streaming_events_silver",
    keys                = ["session_id"],
    sequence_by         = "event_timestamp_ms",
    stored_as_scd_type  = 1,
    ignore_null_updates = True,
    except_column_list  = [
        # Per-event fields — not session level
        "event_id",              # per event UUID
        "event_type",            # per event type
        # Timestamps — per-event, not session level
        # session_end captures the last event timestamp for Gold
        # session_start and session_start_ms already in Gold
        "event_timestamp_ms",    # per-event ms — not session level
        "event_timestamp",       # per-event timestamp — not session level
        # Seek detail — per-event, meaningless at session level
        # Silver has full seek history: direction, from/to positions
        # Gold keeps seek_count only (cumulative total from SDK)
        "seek_from_seconds",
        "seek_direction",
        # Error detail — per-event, last error only misleads
        # Silver has all ERROR events with codes and timestamps
        "error_code",
        # Audit — Silver only
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
        "processing_timestamp",
        "processing_date",
        "processing_lag_bucket",
    ],
)