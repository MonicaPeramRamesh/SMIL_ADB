# =============================================================================
# Streaming Media Intelligence Lakehouse
# Pipeline     : dlt_content_trending
# Catalog      : smil_dev_catalog
# Schema       : smil_gold_schema → content_trending
# Source       : smil_gold_schema.session_summary  (SCD1 Gold)
# Frequency    : Daily — triggered at 10am BST by ADF
#                Runs AFTER dlt_streaming_events updates session_summary
#
# ─────────────────────────────────────────────────────────────────────────────
# DESIGN DECISIONS
# ─────────────────────────────────────────────────────────────────────────────
#
# NO BRONZE / SILVER
#   session_summary is already Gold quality — SCD1, typed, validated
#   Gold → Gold derived table — consistent with subscription_revenue
#   and user_churn_detection patterns
#
# YESTERDAY ONLY
#   Filter: session_date = current_date() - 1
#   Pipeline runs at 10am BST — today is still streaming
#   Yesterday is complete — no partial data
#   session_summary partitioned by session_date → partition pruning
#   Only one partition scanned — efficient
#
# TRENDING = POPULARITY SIGNAL
#   unique_viewers  → how many different people watched
#   total_sessions  → how many total watches (virality — rewatches count)
#   These two together tell the trending story
#   Content performance (completion, drop) is a separate concern
#
# DEVICE CONTEXT
#   mobile_sessions vs smarttv_sessions
#   Different content strategy per device
#   Trending on SmartTV = family prime-time content
#   Trending on Mobile  = commute/casual content
#
# GEOGRAPHY
#   top_country — where most viewers are from
#   Localisation and content licensing decisions
#   MODE via groupBy + rank — most frequent country per content
#
# QUALITY HEALTH
#   avg_buffering_count — trending content with high buffering = CDN issue
#   Ops team must scale infrastructure when content spikes
#
# ─────────────────────────────────────────────────────────────────────────────
# PIPELINE DEPENDENCY
# ─────────────────────────────────────────────────────────────────────────────
#   Must run AFTER:
#     dlt_streaming_events → session_summary populated with yesterday's data
#
#   ADF ordering:
#     Task 1 : dlt_streaming_events  (continuous — always running)
#     Task 2 : dlt_content_trending  (daily 10am BST — depends on Task 1)
#
# ─────────────────────────────────────────────────────────────────────────────
# POWER BI DERIVES FROM THIS TABLE
# ─────────────────────────────────────────────────────────────────────────────
#   trending_rank   = RANK() OVER (ORDER BY unique_viewers DESC)
#   device_split %  = mobile_sessions / total_sessions × 100
#   viral_signal    = total_sessions / unique_viewers > 1.5
#                     same users watching multiple times
# =============================================================================

import dlt
from pyspark.sql.functions import (
    col, when, lit,
    count, countDistinct,
    avg, round as spark_round,
    current_date, current_timestamp,
    from_utc_timestamp,
    row_number,
)
from pyspark.sql.window import Window


# =============================================================================
# CONFIG
# =============================================================================

CATALOG     = "smil_dev_catalog"
GOLD_SCHEMA = "smil_gold_schema"

TZ = "Europe/London"    # BST/GMT — consistent with all other pipelines


# =============================================================================
# CONTENT TRENDING
#
# Grain: content_id × session_date (yesterday)
# =============================================================================

@dlt.table(
    name    = f"`{CATALOG}`.`{GOLD_SCHEMA}`.content_trending",
    comment = (
        "Daily content trending. One row per content per day. "
        "Reflects yesterday's viewing data only — pipeline runs at 10am BST. "
        "Trending signal: unique_viewers + total_sessions. "
        "Device context: mobile vs SmartTV sessions. "
        "Geography: top country per content. "
        "Quality health: avg buffering — ops infra alert signal. "
        "Derived from session_summary Gold — no new source."
    ),
    table_properties = {
        "delta.autoOptimize.optimizeWrite"   : "true",
        "delta.autoOptimize.autoCompact"     : "true",
        "delta.deletedFileRetentionDuration" : "interval 7 days",
        "quality"                            : "gold",
    },
    partition_cols = ["processing_date"],
)
def content_trending():

    # ── Step 1 — Yesterday's sessions only ────────────────────────────────────
    # session_summary partitioned by session_date
    # Filter = yesterday → only one partition scanned
    # Today is still streaming — never read today's incomplete data
    yesterday = current_date() - lit(1)

    sessions = (
        dlt.read(f"`{CATALOG}`.`{GOLD_SCHEMA}`.session_summary")
        .filter(col("session_date") == yesterday)
    )

    # ── Step 2 — Core trending aggregation ────────────────────────────────────
    trending = (
        sessions
        .groupBy("content_id", "session_date")
        .agg(
            # ── Trending signal ───────────────────────────────────────────────
            # unique_viewers — primary trending metric
            # how many DIFFERENT people watched this content yesterday
            countDistinct("user_id")
                .alias("unique_viewers"),

            # total_sessions — virality signal
            # includes rewatches — same user watching twice = 2 sessions
            count("session_id")
                .alias("total_sessions"),

            # ── Device context ────────────────────────────────────────────────
            # Trending on SmartTV = family prime-time content
            # Trending on Mobile  = commute / casual content
            count(
                when(col("device_type") == "Mobile", col("session_id"))
            ).alias("mobile_sessions"),

            count(
                when(col("device_type") == "SmartTV", col("session_id"))
            ).alias("smarttv_sessions"),

            # ── Quality health ────────────────────────────────────────────────
            # Trending content with high buffering = CDN / infra issue
            # Ops team must scale when content spikes
            spark_round(
                avg(col("buffering_count")), 2
            ).alias("avg_buffering_count"),
        )
    )

    # ── Step 3 — Top country per content ──────────────────────────────────────
    # MODE — most frequent country for this content yesterday
    # Used for localisation and content licensing decisions
    # Approach: count sessions per content × country, keep rank 1
    country_counts = (
        sessions
        .groupBy("content_id", "country")
        .agg(
            count("session_id").alias("country_session_count")
        )
    )

    country_window = Window.partitionBy("content_id") \
                           .orderBy(col("country_session_count").desc())

    top_country = (
        country_counts
        .withColumn("country_rank", row_number().over(country_window))
        .filter(col("country_rank") == 1)
        .select(
            "content_id",
            col("country").alias("top_country"),
        )
    )

    # ── Step 4 — JOIN trending + top_country ──────────────────────────────────
    result = trending.join(top_country, on="content_id", how="left")

    # ── Step 5 — Add audit columns ────────────────────────────────────────────
    return (
        result
        .withColumn("processing_timestamp",
            from_utc_timestamp(current_timestamp(), TZ))
        .withColumn("processing_date",
            col("processing_timestamp").cast("date"))
        .select(
            # DIMENSIONS
            "content_id",
            "session_date",
            # TRENDING SIGNAL
            "unique_viewers",
            "total_sessions",
            # DEVICE CONTEXT
            "mobile_sessions",
            "smarttv_sessions",
            # GEOGRAPHY
            "top_country",
            # QUALITY HEALTH
            "avg_buffering_count",
            # AUDIT
            "processing_timestamp",
            "processing_date",
        )
    )

