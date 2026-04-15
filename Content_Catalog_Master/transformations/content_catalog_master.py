# =============================================================================
# Streaming Media Intelligence Lakehouse
# Pipeline     : dlt_content_catalog_master
# Catalog      : smil_dev_catalog
# Schemas      : smil_bronze_schema      →  content_catalog_bronze
#                smil_quarantine_schema  →  content_catalog_quarantine
#                smil_silver_schema      →  content_catalog_silver
#                                        →  cast_crew_silver
#                smil_gold_schema        →  content_catalog_master
#                                        →  cast_crew_master
# Source       : CSV (semicolon) — SFTP → ADLS via ADF
# Frequency    : Weekly — triggered by ADF
#
# ─────────────────────────────────────────────────────────────────────────────
# DESIGN DECISIONS
# ─────────────────────────────────────────────────────────────────────────────
#
# BRONZE
#   Auto Loader (cloudFiles) — incremental, checkpoint-based
#   Schema hints: duration_mins INT, no_of_episodes INT, modified_timestamp STRING
#   Schema evolution ON — new source columns auto-captured
#   3 audit columns: processing_timestamp, processing_date, file_name
#
# VIEW
#   dlt.read_stream from Bronze — streaming, only new rows per run
#   Pure validation filter — no transformations
#   Both Silver tables read from this view — filter written once (DRY)
#
# QUARANTINE
#   dlt.read_stream from Bronze — exact inverse of view
#   Raw values preserved, one rejection reason per row
#
# SILVER
#   dlt.read_stream from view — streaming, only new rows per run
#   No window dedup — Gold apply_changes handles ordering via modified_timestamp
#   Responsibilities: standardise types, parse dates, compute content_hash
#
# CONTENT_HASH
#   MD5 of pure business fields only
#   modified_timestamp excluded — it is sequence_by, not a business descriptor
#     including it opens a new SCD2 row on every timestamp bump
#     even when no actual business field changed
#   is_deleted_flag excluded — handled by apply_as_deletes
#   partner_id included — re-assignment to different partner = real business change
#
# GOLD
#   SCD Type 2 via dlt.apply_changes
#   sequence_by = modified_timestamp — full timestamp, correct for late-arriving data
#   except_column_list removes audit + processing columns — not stored in Gold
#   Deletion visible via __END_AT only — is_deleted_flag not stored
#   create_streaming_table created ONCE — apply_changes merges incrementally
#
# ─────────────────────────────────────────────────────────────────────────────
# MANDATORY FIELDS
# ─────────────────────────────────────────────────────────────────────────────
#   content_id, title, language, duration_mins, content_status,
#   director, cast, partner_id, age_rating,
#   added_date, modified_timestamp, is_deleted_flag
# =============================================================================

import dlt
from pyspark.sql.functions import (
    col, trim, upper, lit, when, coalesce,
    to_date, to_timestamp, split, element_at, posexplode,
    regexp_replace, md5, concat_ws,
    current_timestamp, from_utc_timestamp, expr,
)
from pyspark.sql.types import IntegerType, BooleanType


# =============================================================================
# CONFIG
# =============================================================================

CATALOG           = "smil_dev_catalog"
BRONZE_SCHEMA     = "smil_bronze_schema"
QUARANTINE_SCHEMA = "smil_quarantine_schema"
SILVER_SCHEMA     = "smil_silver_schema"
GOLD_SCHEMA       = "smil_gold_schema"

SOURCE_BASE = dbutils.secrets.get(scope="smil-scope", key="source-path")
SOURCE_PATH = f"{SOURCE_BASE}/master_data/content_catalog/"


# =============================================================================
# CONSTANTS
# =============================================================================

TZ = "Europe/London"    # BST / GMT

VALID_CONTENT_TYPES = ["Movie", "Series"]
VALID_AGE_RATINGS   = ["U", "UA", "A", "S"]

SOURCE_DATE_FORMATS = [
    "yyyy-MM-dd",
    "dd/MM/yyyy",
    "dd-MM-yyyy",
    "MM/dd/yyyy",
    "yyyyMMdd",
]

MODIFIED_TIMESTAMP_FORMAT = "yyyy-MM-dd HH:mm:ss"

# SCD2 tracked columns
# content_hash included — new SCD row only on real business field changes
# partner_id included — content re-assigned to different partner = new SCD2 row
# is_deleted_flag excluded — apply_as_deletes + except_column_list handles it
TRACK_HISTORY_COLS = [
    "title", "content_type", "genre", "sub_genre",
    "language", "dubbed_languages", "release_date",
    "duration_mins", "age_rating", "content_status",
    "partner_id", "country",
    "added_date", "modified_timestamp",
    "no_of_episodes",
    "content_hash",
]


# =============================================================================
# HELPERS
# =============================================================================

def parse_date_any_format(column_name: str):
    """
    Try every known source date format in order via coalesce.
    Returns DateType — null if none of the formats match.
    Used for: release_date, added_date.
    """
    return coalesce(*[
        to_date(col(column_name), fmt)
        for fmt in SOURCE_DATE_FORMATS
    ])


def parse_modified_timestamp(column_name: str = "modified_timestamp"):
    """
    Parse modified_timestamp string → TimestampType.
    Fixed source format: yyyy-MM-dd HH:mm:ss
    Full precision — handles same-day ordering correctly.
    """
    return to_timestamp(col(column_name), MODIFIED_TIMESTAMP_FORMAT)


def normalise_is_deleted(column_name: str = "is_deleted_flag"):
    """
    Normalise is_deleted_flag string → BooleanType.
    Y / YES / 1 / TRUE → True    everything else → False
    """
    return (
        when(
            upper(trim(col(column_name))).isin("Y", "YES", "1", "TRUE"),
            True
        )
        .otherwise(False)
        .cast(BooleanType())
    )


# =============================================================================
# VALID CONDITION  —  defined ONCE
#
# View       → .filter( get_valid_condition())   clean rows pass downstream
# Quarantine → .filter(~get_valid_condition())   rejected rows captured here
#
# String fields  : isNotNull() + trim() != ""
# Integer fields : isNotNull() + != 0
# Mandatory dates: isNotNull() + trim() != "" + parseable by known format
# Optional dates : null / empty allowed — if present must parse
# =============================================================================

def get_valid_condition():
    return (
        # ── Mandatory string fields — not null, not empty ─────────────────
        col("content_id").isNotNull()
        & (trim(col("content_id"))         != "")

        & col("title").isNotNull()
        & (trim(col("title"))              != "")

        & col("language").isNotNull()
        & (trim(col("language"))           != "")

        & col("content_status").isNotNull()
        & (trim(col("content_status"))     != "")

        & col("is_deleted_flag").isNotNull()
        & (trim(col("is_deleted_flag"))    != "")

        & col("director").isNotNull()
        & (trim(col("director"))           != "")

        & col("cast").isNotNull()
        & (trim(col("cast"))               != "")

        # ── partner_id — mandatory, FK to content_partner_master ──────────
        & col("partner_id").isNotNull()
        & (trim(col("partner_id"))         != "")

        # ── duration_mins (IntegerType) — not null, not zero ──────────────
        & col("duration_mins").isNotNull()
        & (col("duration_mins")            != 0)

        # ── content_type — Movie or Series only ───────────────────────────
        & col("content_type").isNotNull()
        & (trim(col("content_type"))       != "")
        & upper(trim(col("content_type"))).isin(
            [c.upper() for c in VALID_CONTENT_TYPES]
        )

        # ── age_rating — mandatory for all content ────────────────────────
        & col("age_rating").isNotNull()
        & (trim(col("age_rating"))         != "")
        & upper(trim(col("age_rating"))).isin(
            [r.upper() for r in VALID_AGE_RATINGS]
        )

        # ── added_date — mandatory + parseable ────────────────────────────
        & col("added_date").isNotNull()
        & (trim(col("added_date"))         != "")
        & parse_date_any_format("added_date").isNotNull()

        # ── modified_timestamp — mandatory + parseable ────────────────────
        # Full timestamp yyyy-MM-dd HH:mm:ss — fixed format from source
        # Used directly as sequence_by in Gold — correct for late-arriving data
        & col("modified_timestamp").isNotNull()
        & (trim(col("modified_timestamp")) != "")
        & parse_modified_timestamp().isNotNull()

        # ── release_date — optional; if present must parse ─────────────────
        & (
            col("release_date").isNull()
            | (trim(col("release_date")) == "")
            | parse_date_any_format("release_date").isNotNull()
        )
    )


# =============================================================================
# REJECTION REASON  —  mirrors get_valid_condition() check-by-check
#
# Order matters — first failing check wins.
# Tells the business team exactly what to fix at source.
# =============================================================================

def get_rejection_reason():
    return (
        when(
            col("content_id").isNull() | (trim(col("content_id")) == ""),
            "MISSING_CONTENT_ID")

        .when(
            col("title").isNull() | (trim(col("title")) == ""),
            "MISSING_TITLE")

        .when(
            col("language").isNull() | (trim(col("language")) == ""),
            "MISSING_LANGUAGE")

        .when(
            col("content_status").isNull() | (trim(col("content_status")) == ""),
            "MISSING_CONTENT_STATUS")

        .when(
            col("is_deleted_flag").isNull() | (trim(col("is_deleted_flag")) == ""),
            "MISSING_IS_DELETED_FLAG")

        .when(
            col("director").isNull() | (trim(col("director")) == ""),
            "MISSING_DIRECTOR")

        .when(
            col("cast").isNull() | (trim(col("cast")) == ""),
            "MISSING_CAST")

        # ── partner_id — FK to content_partner_master ─────────────────────
        .when(
            col("partner_id").isNull() | (trim(col("partner_id")) == ""),
            "MISSING_PARTNER_ID")

        .when(
            col("duration_mins").isNull() | (col("duration_mins") == 0),
            "MISSING_OR_ZERO_DURATION_MINS")

        .when(
            col("content_type").isNull()
            | (trim(col("content_type")) == "")
            | ~upper(trim(col("content_type"))).isin(
                [c.upper() for c in VALID_CONTENT_TYPES]
            ),
            "INVALID_CONTENT_TYPE")

        .when(
            col("age_rating").isNull() | (trim(col("age_rating")) == ""),
            "MISSING_AGE_RATING")

        .when(
            ~upper(trim(col("age_rating"))).isin(
                [r.upper() for r in VALID_AGE_RATINGS]
            ),
            "INVALID_AGE_RATING")

        .when(
            col("added_date").isNull() | (trim(col("added_date")) == ""),
            "MISSING_ADDED_DATE")

        .when(
            parse_date_any_format("added_date").isNull(),
            "UNPARSEABLE_ADDED_DATE")

        .when(
            col("modified_timestamp").isNull() | (trim(col("modified_timestamp")) == ""),
            "MISSING_MODIFIED_TIMESTAMP")

        .when(
            parse_modified_timestamp().isNull(),
            "UNPARSEABLE_MODIFIED_TIMESTAMP")

        .when(
            col("release_date").isNotNull()
            & (trim(col("release_date")) != "")
            & parse_date_any_format("release_date").isNull(),
            "UNPARSEABLE_RELEASE_DATE")

        .otherwise("UNKNOWN")
    )


# =============================================================================
# BRONZE  —  smil_dev_catalog.smil_bronze_schema.content_catalog_bronze
#
# Raw ingestion — as-is from source.
# Schema hints: duration_mins INT, no_of_episodes INT, modified_timestamp STRING
#   Prevents column resolution errors on pipeline restarts.
# Schema evolution ON — new source columns captured automatically.
# 3 audit columns: processing_timestamp, processing_date, file_name.
# =============================================================================

@dlt.table(
    name    = f"`{CATALOG}`.`{BRONZE_SCHEMA}`.content_catalog_bronze",
    comment = (
        "Raw content catalog. As-is from source. Schema evolution ON. "
        "Schema hints: duration_mins INT, no_of_episodes INT, modified_timestamp STRING. "
        "3 audit columns: processing_timestamp, processing_date, file_name."
    ),
    table_properties = {
        "delta.autoOptimize.optimizeWrite"   : "true",
        "delta.autoOptimize.autoCompact"     : "true",
        "delta.deletedFileRetentionDuration" : "interval 7 days",
        "quality"                            : "bronze",
    },
)
def content_catalog_bronze():

    df = (
        spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format",    "csv")
            .option("sep",                  ";")
            .option("header",               "true")
            .option("cloudFiles.schemaHints",
                    "duration_mins INT, no_of_episodes INT, modified_timestamp STRING")
            .load(SOURCE_PATH)
    )

    # Trim column name whitespace — common in SFTP-sourced CSV files
    for c in df.columns:
        if c.strip() != c:
            df = df.withColumnRenamed(c, c.strip())

    return (
        df
        .withColumn("processing_timestamp",
            from_utc_timestamp(current_timestamp(), TZ))
        .withColumn("processing_date",
            col("processing_timestamp").cast("date"))
        .withColumn("file_name",
            col("_metadata.file_name"))
    )


# =============================================================================
# VIEW  —  content_catalog_valid
#
# Streaming view — dlt.read_stream from Bronze
# Only new rows from current run pass through
# Pure validation filter — no transformations
# Both Silver tables read from this view via dlt.read_stream
# =============================================================================

@dlt.view(name="content_catalog_valid")
def content_catalog_valid():
    return (
        dlt.read_stream(
            f"`{CATALOG}`.`{BRONZE_SCHEMA}`.content_catalog_bronze"
        )
        .filter(get_valid_condition())
    )


# =============================================================================
# QUARANTINE  —  smil_dev_catalog.smil_quarantine_schema.content_catalog_quarantine
#
# Exact inverse of the valid view — ~get_valid_condition()
# Reads from Bronze directly — raw values preserved as source sent them
# Every row that fails any check lands here with one readable reason
# Business team fixes at source and resends — we do not fix their data
# =============================================================================

@dlt.table(
    name    = f"`{CATALOG}`.`{QUARANTINE_SCHEMA}`.content_catalog_quarantine",
    comment = (
        "Rejected records. One rejection reason per row. "
        "Raw values preserved. Returned to business team to fix at source."
    ),
    table_properties = {
        "delta.autoOptimize.optimizeWrite"   : "true",
        "delta.autoOptimize.autoCompact"     : "true",
        "delta.deletedFileRetentionDuration" : "interval 7 days",
        "quality"                            : "bronze",
    },
)
def content_catalog_quarantine():
    return (
        dlt.read_stream(
            f"`{CATALOG}`.`{BRONZE_SCHEMA}`.content_catalog_bronze"
        )
        .filter(~get_valid_condition())
        .withColumn("_rejection_reason",
            get_rejection_reason())
        .withColumn("_quarantine_timestamp",
            from_utc_timestamp(current_timestamp(), TZ))
    )


# =============================================================================
# SILVER  —  smil_dev_catalog.smil_silver_schema.content_catalog_silver
#
# dlt.read_stream from view — only new rows per run, not a full Bronze scan
# No window dedup — Gold apply_changes handles dedup via modified_timestamp
# CDF ON — Gold SCD2 reads only changed rows
# =============================================================================

@dlt.table(
    name    = f"`{CATALOG}`.`{SILVER_SCHEMA}`.content_catalog_silver",
    comment = (
        "Validated and standardised content catalog. "
        "Dates parsed to DateType. modified_timestamp to TimestampType. "
        "partner_id — FK to content_partner_master. "
        "Streaming — no window dedup. Gold apply_changes orders via modified_timestamp. "
        "CDF ON."
    ),
    table_properties = {
        "delta.autoOptimize.optimizeWrite"   : "true",
        "delta.autoOptimize.autoCompact"     : "true",
        "delta.deletedFileRetentionDuration" : "interval 7 days",
        "delta.enableChangeDataFeed"         : "true",
        "quality"                            : "silver",
    },
)
def content_catalog_silver():

    df = dlt.read_stream("content_catalog_valid")

    # ── 1. Parse raw date strings → DateType ──────────────────────────────
    # View validated parseability — safe to parse here without null risk
    df = df.withColumn("release_date", parse_date_any_format("release_date"))
    df = df.withColumn("added_date",   parse_date_any_format("added_date"))

    # ── 2. Parse modified_timestamp string → TimestampType ────────────────
    # Full precision yyyy-MM-dd HH:mm:ss — same-day ordering correct
    df = df.withColumn("modified_timestamp", parse_modified_timestamp())

    # ── 3. content_type — enforce exact casing ────────────────────────────
    df = df.withColumn("content_type",
        when(upper(trim(col("content_type"))) == "MOVIE",   "Movie")
        .when(upper(trim(col("content_type"))) == "SERIES", "Series")
    )

    # ── 4. content_status — normalise casing ──────────────────────────────
    df = df.withColumn("content_status",
        when(upper(trim(col("content_status"))) == "ACTIVE",    "Active")
        .when(upper(trim(col("content_status"))) == "INACTIVE", "Inactive")
        .when(upper(trim(col("content_status"))) == "UPCOMING", "Upcoming")
        .otherwise(trim(col("content_status")))
    )

    # ── 5. age_rating — uppercase trim ────────────────────────────────────
    df = df.withColumn("age_rating",
        upper(trim(col("age_rating"))))

    # ── 6. is_deleted_flag — normalise to Boolean ─────────────────────────
    df = df.withColumn("is_deleted_flag", normalise_is_deleted())

    # ── 7. no_of_episodes — null for Movies ───────────────────────────────
    df = df.withColumn("no_of_episodes",
        when(col("content_type") == "Series",
            col("no_of_episodes").cast(IntegerType())
        ).otherwise(lit(None))
    )

    # ── 8. content_hash — MD5 of pure business fields only ────────────────
    # modified_timestamp excluded — it is sequence_by, not a business descriptor
    #   every timestamp bump changes the hash → phantom SCD2 rows on unchanged data
    # is_deleted_flag excluded — handled by apply_as_deletes
    # partner_id included — content re-assigned to different partner = new SCD2 row
    df = df.withColumn("content_hash",
        md5(concat_ws("|",
            col("title"),
            col("content_type"),
            col("genre"),
            col("sub_genre"),
            col("language"),
            col("dubbed_languages"),
            col("release_date").cast("string"),
            col("duration_mins").cast("string"),
            col("age_rating"),
            col("content_status"),
            col("partner_id"),
            col("country"),
            col("added_date").cast("string"),
            col("no_of_episodes").cast("string"),
        ))
    )

    # ── 9. Final select — explicit columns only ───────────────────────────
    return df.select(
        "content_id",
        "title",
        "content_type",
        "genre",
        "sub_genre",
        "language",
        "dubbed_languages",
        "release_date",
        "duration_mins",
        "age_rating",
        "content_status",
        "partner_id",           # FK to content_partner_master
        "country",
        "added_date",
        "modified_timestamp",
        "is_deleted_flag",
        "no_of_episodes",
        "content_hash",
        "processing_timestamp",
        "processing_date",
        "file_name",
    )


# =============================================================================
# SILVER  —  smil_dev_catalog.smil_silver_schema.cast_crew_silver
#
# dlt.read_stream from view — only new rows per run
# Explodes pipe-separated cast + director → one row per person per content
# billing_order preserved — position in the pipe list (1-based)
# Director always billing_order = 1, role = Director
# No window dedup — Gold apply_changes handles via sequence_by
# CDF ON
# =============================================================================

@dlt.table(
    name    = f"`{CATALOG}`.`{SILVER_SCHEMA}`.cast_crew_silver",
    comment = (
        "Cast and crew. One row per person per content. "
        "Streaming — no window dedup. Gold apply_changes orders via sequence_by. "
        "CDF ON."
    ),
    table_properties = {
        "delta.autoOptimize.optimizeWrite"   : "true",
        "delta.autoOptimize.autoCompact"     : "true",
        "delta.deletedFileRetentionDuration" : "interval 7 days",
        "delta.enableChangeDataFeed"         : "true",
        "quality"                            : "silver",
    },
)
def cast_crew_silver():

    df = (
        dlt.read_stream("content_catalog_valid")
        .select(
            "content_id",
            "cast",
            "director",
            "is_deleted_flag",
            "modified_timestamp",
            "processing_timestamp",
            "processing_date",
            "file_name",
        )
        .withColumn("is_deleted_flag", normalise_is_deleted())
        # sequence_by — full timestamp precision, no processing_timestamp fallback
        # past data arriving today has old modified_timestamp → correct order
        .withColumn("sequence_by",
            parse_modified_timestamp("modified_timestamp"))
    )

    # ── Cast members — one row per actor ──────────────────────────────────
    # posexplode gives 0-based position → +1 for 1-based billing_order
    cast_df = (
        df
        .filter(col("cast").isNotNull() & (trim(col("cast")) != ""))
        .withColumn("cast_members",
            split(regexp_replace(col("cast"), "\\s*\\|\\s*", "|"), "\\|"))
        .select(
            "content_id", "is_deleted_flag",
            "sequence_by", "processing_timestamp", "processing_date", "file_name",
            posexplode("cast_members").alias("billing_order", "person_name"),
        )
        .withColumn("billing_order",
            (col("billing_order") + 1).cast(IntegerType()))
        .withColumn("person_name", trim(col("person_name")))
        .withColumn("role", lit("Actor"))
    )

    # ── Director — first billed only ──────────────────────────────────────
    director_df = (
        df
        .filter(col("director").isNotNull() & (trim(col("director")) != ""))
        .withColumn("person_name",
            trim(element_at(split(col("director"), "\\|"), 1)))
        .withColumn("role",          lit("Director"))
        .withColumn("billing_order", lit(1).cast(IntegerType()))
        .select(
            "content_id", "is_deleted_flag",
            "sequence_by", "processing_timestamp", "processing_date", "file_name",
            "billing_order", "person_name", "role",
        )
    )

    # ── Combine cast + director ────────────────────────────────────────────
    combined = cast_df.unionByName(director_df)

    # ── Remove empty person names after explode + trim ────────────────────
    combined = combined.filter(
        col("person_name").isNotNull() & (trim(col("person_name")) != "")
    )

    return combined.select(
        "content_id",
        "person_name",
        "role",
        "billing_order",
        "is_deleted_flag",
        "sequence_by",
        "processing_timestamp",
        "processing_date",
        "file_name",
    )


# =============================================================================
# GOLD  —  smil_dev_catalog.smil_gold_schema.content_catalog_master
#
# SCD Type 2 — full history. Single source of truth for content metadata.
# sequence_by = modified_timestamp — full timestamp, correct for late-arriving data
# content_hash in track_history — new SCD row only on real business field changes
# partner_id in track_history — content re-assigned to different partner = new SCD2 row
# except_column_list — audit + processing columns not stored in Gold
# Deletion visible via __END_AT only
# =============================================================================

dlt.create_streaming_table(
    name    = f"`{CATALOG}`.`{GOLD_SCHEMA}`.content_catalog_master",
    comment = (
        "Content master. SCD Type 2. Full history. "
        "Single source of truth for content metadata. "
        "partner_id — FK to content_partner_master. "
        "Audit columns excluded. Deletion visible via __END_AT only."
    ),
    table_properties = {
        "delta.autoOptimize.optimizeWrite"   : "true",
        "delta.autoOptimize.autoCompact"     : "true",
        "delta.deletedFileRetentionDuration" : "interval 7 days",
        "delta.tuneFileSizesForRewrites"     : "true",
        "quality"                            : "gold",
    },
)

dlt.apply_changes(
    target             = f"`{CATALOG}`.`{GOLD_SCHEMA}`.content_catalog_master",
    source             = f"`{CATALOG}`.`{SILVER_SCHEMA}`.content_catalog_silver",
    keys               = ["content_id"],
    sequence_by        = "modified_timestamp",
    stored_as_scd_type = 2,
    apply_as_deletes   = expr("is_deleted_flag = true"),
    except_column_list = [
        "is_deleted_flag",       # processed by apply_as_deletes — not stored
        "file_name",             # audit — Silver only
        "processing_date",       # audit — Silver only
        "processing_timestamp",  # audit — Silver only
    ],
    track_history_column_list = TRACK_HISTORY_COLS,
)


# =============================================================================
# GOLD  —  smil_dev_catalog.smil_gold_schema.cast_crew_master
#
# SCD Type 2 — full history of cast and crew per content.
# Composite key: content_id + person_name + role
# track_history on billing_order only — new SCD row when position changes
# except_column_list — audit + processing columns not stored in Gold
# =============================================================================

dlt.create_streaming_table(
    name    = f"`{CATALOG}`.`{GOLD_SCHEMA}`.cast_crew_master",
    comment = (
        "Cast and crew master. SCD Type 2. Full history. "
        "Audit columns excluded. Deletion visible via __END_AT only."
    ),
    table_properties = {
        "delta.autoOptimize.optimizeWrite"   : "true",
        "delta.autoOptimize.autoCompact"     : "true",
        "delta.deletedFileRetentionDuration" : "interval 7 days",
        "delta.tuneFileSizesForRewrites"     : "true",
        "quality"                            : "gold",
    },
)

dlt.apply_changes(
    target             = f"`{CATALOG}`.`{GOLD_SCHEMA}`.cast_crew_master",
    source             = f"`{CATALOG}`.`{SILVER_SCHEMA}`.cast_crew_silver",
    keys               = ["content_id", "person_name", "role"],
    sequence_by        = "sequence_by",
    stored_as_scd_type = 2,
    apply_as_deletes   = expr("is_deleted_flag = true"),
    except_column_list = [
        "is_deleted_flag",       # processed by apply_as_deletes — not stored
        "file_name",             # audit — Silver only
        "processing_date",       # audit — Silver only
        "processing_timestamp",  # audit — Silver only
    ],
    track_history_column_list = ["billing_order"],
)