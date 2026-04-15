# =============================================================================
# Streaming Media Intelligence Lakehouse
# Pipeline     : dlt_pricing_plan_master
# Catalog      : smil_dev_catalog
# Schemas      : smil_bronze_schema      →  pricing_plan_bronze
#                smil_quarantine_schema  →  pricing_plan_quarantine
#                smil_silver_schema      →  pricing_plan_silver
#                smil_gold_schema        →  pricing_plan_master
# Source       : Parquet — job_excel_to_parquet writes to bronze container
#                Excel (SharePoint → ADF) → notebook combines 2 sheets →
#                Parquet → master_data/pricing_plan/
# Frequency    : On demand / monthly — triggered by Databricks Workflow
#
# ─────────────────────────────────────────────────────────────────────────────
# DESIGN DECISIONS
# ─────────────────────────────────────────────────────────────────────────────
#
# BRONZE
#   Auto Loader (cloudFiles) — incremental, checkpoint-based
#   Reads notebook-written Parquet from Bronze ADLS path
#   DLT manages its own checkpoint (tracks Bronze Parquet → Silver)
#   Separate from notebook checkpoint (tracks Excel → Bronze Parquet)
#   Two checkpoints, different jobs, zero conflict
#   Schema hints only — fixed schema from notebook, no evolution needed
#   3 audit columns already stamped by notebook — carried as-is through all layers
#
# NO VIEW
#   content_catalog has a view because 2 silver tables consume it (DRY)
#   pricing_plan has only 1 silver table — view adds no value
#   Quarantine reads Bronze via dlt.read_stream with ~get_valid_condition()
#   Silver reads Bronze via dlt.read_stream with @dlt.expect_or_drop
#
# QUARANTINE
#   dlt.read_stream from Bronze — exact inverse of valid condition
#   Raw values preserved — one rejection reason per row
#
# SILVER
#   dlt.read_stream from Bronze
#   @dlt.expect_or_drop enforces mandatory field rules — safety net
#   No window dedup — Gold apply_changes handles ordering via processing_timestamp
#   CDF ON — Gold SCD2 reads only changed rows
#
# PLAN_HASH
#   MD5 of pure business fields only
#   processing_timestamp excluded — it is sequence_by, not a business descriptor
#   is_active excluded — handled by apply_as_deletes
#
# GOLD
#   SCD Type 2 via dlt.apply_changes
#   sequence_by = processing_timestamp — notebook source time, correct for backfills
#   except_column_list removes audit columns — not stored in Gold
#   Deletion via apply_as_deletes = is_active = false — visible via __END_AT only
#
# ─────────────────────────────────────────────────────────────────────────────
# MANDATORY FIELDS
# ─────────────────────────────────────────────────────────────────────────────
#   plan_id, plan_name, price, currency, billing_cycle, is_active, valid_from
# =============================================================================

import dlt
from pyspark.sql.functions import (
    col, trim, upper, lit, when, coalesce,
    to_date,
    regexp_replace,
    md5, concat_ws,
    current_timestamp, from_utc_timestamp, expr,
)
from pyspark.sql.types import IntegerType, BooleanType, DecimalType


# =============================================================================
# CONFIG
# =============================================================================

CATALOG           = "smil_dev_catalog"
BRONZE_SCHEMA     = "smil_bronze_schema"
QUARANTINE_SCHEMA = "smil_quarantine_schema"
SILVER_SCHEMA     = "smil_silver_schema"
GOLD_SCHEMA       = "smil_gold_schema"

TZ = "Europe/London"

# BRONZE_BASE — notebook writes Parquet here, DLT reads from here
# No SOURCE_BASE needed — notebook handles source → Bronze conversion
BRONZE_BASE = dbutils.secrets.get(scope="smil-scope", key="bronze-path")
BRONZE_PATH = f"{BRONZE_BASE}/master_data/pricing_plan/"


# =============================================================================
# CONSTANTS
# =============================================================================

VALID_BILLING_CYCLES  = ["Monthly", "Annual"]
VALID_VIDEO_QUALITIES = ["SD", "HD", "4K"]

SOURCE_DATE_FORMATS = [
    "yyyy-MM-dd",
    "dd/MM/yyyy",
    "dd-MM-yyyy",
    "MM/dd/yyyy",
    "yyyy-MM-dd HH:mm:ss",
]

# SCD2 tracked columns
# plan_hash included  — new SCD2 row only on real business field changes
# is_active excluded  — handled by apply_as_deletes
# audit cols excluded — removed via except_column_list in apply_changes
TRACK_HISTORY_COLS = [
    "plan_name",
    "price",
    "currency",
    "billing_cycle",
    "max_screens",
    "video_quality",
    "trial_days",
    "valid_from",
    "valid_to",
    "promo_code",
    "is_promo",
    "plan_hash",
]


# =============================================================================
# HELPERS
# =============================================================================

def parse_date_any_format(column_name: str):
    """
    Try every known source date format in order via coalesce.
    Returns DateType — null if none of the formats match.
    """
    return coalesce(*[
        to_date(col(column_name), fmt)
        for fmt in SOURCE_DATE_FORMATS
    ])


def parse_price(column_name: str = "price"):
    """
    Strip currency symbol (₹) and non-numeric characters except dot.
    Cast to Decimal(10, 2). Returns null if not a valid number.
    """
    return (
        regexp_replace(col(column_name), "[^0-9.]", "")
        .cast(DecimalType(10, 2))
    )


def normalise_is_active(column_name: str = "is_active"):
    """
    Normalise is_active string → BooleanType.
    TRUE / YES / Y / 1  → True
    FALSE / NO  / N / 0 → False
    anything else       → null
    """
    return (
        when(
            upper(trim(col(column_name))).isin("TRUE", "YES", "Y", "1"),
            True,
        )
        .when(
            upper(trim(col(column_name))).isin("FALSE", "NO", "N", "0"),
            False,
        )
        .otherwise(None)
        .cast(BooleanType())
    )


# =============================================================================
# VALID CONDITION  —  defined ONCE
#
# Bronze → quarantine uses ~get_valid_condition()  rejected rows captured here
# Bronze → silver    uses  get_valid_condition()   via @dlt.expect_or_drop
# =============================================================================

def get_valid_condition():
    return (
        col("plan_id").isNotNull()
        & (trim(col("plan_id"))                != "")

        & col("plan_name").isNotNull()
        & (trim(col("plan_name"))              != "")

        & col("price").isNotNull()
        & (trim(col("price"))                  != "")
        & parse_price("price").isNotNull()

        & col("currency").isNotNull()
        & (trim(col("currency"))               != "")

        & col("billing_cycle").isNotNull()
        & (trim(col("billing_cycle"))          != "")

        & col("is_active").isNotNull()
        & (trim(col("is_active"))              != "")

        & col("valid_from").isNotNull()
        & (trim(col("valid_from"))             != "")
        & parse_date_any_format("valid_from").isNotNull()

        # valid_to — null allowed OR parseable yyyy-MM-dd
        # empty string → quarantine (UNPARSEABLE_VALID_TO)
        & (
            col("valid_to").isNull()
            | parse_date_any_format("valid_to").isNotNull()
        )
    )


# =============================================================================
# REJECTION REASON  —  mirrors get_valid_condition() check-by-check
# =============================================================================

def get_rejection_reason():
    return (
        when(
            col("plan_id").isNull(),
            "MISSING_PLAN_ID")

        .when(
            trim(col("plan_id")) == "",
            "WHITESPACE_PLAN_ID")

        .when(
            col("plan_name").isNull() | (trim(col("plan_name")) == ""),
            "MISSING_PLAN_NAME")

        .when(
            col("price").isNull() | (trim(col("price")) == ""),
            "MISSING_PRICE")

        .when(
            parse_price("price").isNull(),
            "UNPARSEABLE_PRICE")

        .when(
            col("currency").isNull() | (trim(col("currency")) == ""),
            "MISSING_CURRENCY")

        .when(
            col("billing_cycle").isNull() | (trim(col("billing_cycle")) == ""),
            "MISSING_BILLING_CYCLE")

        .when(
            col("is_active").isNull() | (trim(col("is_active")) == ""),
            "MISSING_IS_ACTIVE")

        .when(
            col("valid_from").isNull() | (trim(col("valid_from")) == ""),
            "MISSING_VALID_FROM")

        .when(
            parse_date_any_format("valid_from").isNull(),
            "UNPARSEABLE_VALID_FROM")

        .when(
            col("valid_to").isNotNull()
            & parse_date_any_format("valid_to").isNull(),
            "UNPARSEABLE_VALID_TO")

        .otherwise("UNKNOWN")
    )


# =============================================================================
# BRONZE  —  smil_dev_catalog.smil_bronze_schema.pricing_plan_bronze
#
# Reads notebook-written Parquet from BRONZE_PATH via Auto Loader.
# DLT manages its own internal checkpoint here — separate from notebook checkpoint.
#   Notebook checkpoint : tracks which Excel files converted to Parquet
#   DLT checkpoint      : tracks which Parquet files read into Silver
#   Two checkpoints, different jobs, zero conflict
# Schema hints only — fixed schema from notebook, no evolution needed.
# 3 audit columns already stamped by notebook — carried as-is through all layers.
# =============================================================================

@dlt.table(
    name    = f"`{CATALOG}`.`{BRONZE_SCHEMA}`.pricing_plan_bronze",
    comment = (
        "Raw pricing plans. As-is from notebook Parquet conversion. "
        "Reads from Bronze ADLS path — DLT checkpoint separate from notebook checkpoint. "
        "Schema hints: max_screens INT, trial_days INT. "
        "3 audit columns stamped by notebook: "
        "processing_timestamp, processing_date, file_name."
    ),
    table_properties = {
        "delta.autoOptimize.optimizeWrite"   : "true",
        "delta.autoOptimize.autoCompact"     : "true",
        "delta.deletedFileRetentionDuration" : "interval 7 days",
        "quality"                            : "bronze",
    },
)
def pricing_plan_bronze():
    return (
        spark.readStream
            .format("delta")     # notebook writes Delta — read via Delta streaming
            .load(BRONZE_PATH)   # _delta_log tracks new rows — no schemaLocation needed
    )


# =============================================================================
# QUARANTINE  —  smil_dev_catalog.smil_quarantine_schema.pricing_plan_quarantine
#
# dlt.read_stream from Bronze — exact inverse of valid condition
# Raw values preserved — one rejection reason per row
# =============================================================================

@dlt.table(
    name    = f"`{CATALOG}`.`{QUARANTINE_SCHEMA}`.pricing_plan_quarantine",
    comment = (
        "Rejected pricing plan records. One rejection reason per row. "
        "Raw values preserved. Returned to business team to fix at source."
    ),
    table_properties = {
        "delta.autoOptimize.optimizeWrite"   : "true",
        "delta.autoOptimize.autoCompact"     : "true",
        "delta.deletedFileRetentionDuration" : "interval 7 days",
        "quality"                            : "bronze",
    },
)
def pricing_plan_quarantine():
    return (
        dlt.read_stream(
            f"`{CATALOG}`.`{BRONZE_SCHEMA}`.pricing_plan_bronze"
        )
        .filter(~get_valid_condition())
        .withColumn("_rejection_reason", get_rejection_reason())
    )


# =============================================================================
# SILVER  —  smil_dev_catalog.smil_silver_schema.pricing_plan_silver
#
# dlt.read_stream from Bronze — only new rows per run
# @dlt.expect_or_drop safety net — quarantine should capture all bad rows first
# No window dedup — Gold apply_changes handles ordering via processing_timestamp
# CDF ON — Gold SCD2 reads only changed rows
# =============================================================================

@dlt.table(
    name    = f"`{CATALOG}`.`{SILVER_SCHEMA}`.pricing_plan_silver",
    comment = (
        "Validated and standardised pricing plans. "
        "Dates parsed to DateType. price stripped and cast to Decimal(10,2). "
        "Streaming — no window dedup. Gold apply_changes orders via processing_timestamp. "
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
@dlt.expect_or_drop("valid_plan_id",       "plan_id IS NOT NULL AND trim(plan_id) != ''")
@dlt.expect_or_drop("valid_plan_name",     "plan_name IS NOT NULL AND trim(plan_name) != ''")
@dlt.expect_or_drop("valid_price",         "price IS NOT NULL AND trim(price) != ''")
@dlt.expect_or_drop("valid_currency",      "currency IS NOT NULL AND trim(currency) != ''")
@dlt.expect_or_drop("valid_billing_cycle", "billing_cycle IS NOT NULL AND trim(billing_cycle) != ''")
@dlt.expect_or_drop("valid_is_active",     "is_active IS NOT NULL AND trim(is_active) != ''")
@dlt.expect_or_drop("valid_valid_from",    "valid_from IS NOT NULL AND trim(valid_from) != ''")
def pricing_plan_silver():

    df = dlt.read_stream(
        f"`{CATALOG}`.`{BRONZE_SCHEMA}`.pricing_plan_bronze"
    )

    # ── 1. Parse valid_from → DateType ────────────────────────────────────
    df = df.withColumn("valid_from", parse_date_any_format("valid_from"))

    # ── 2. Parse valid_to → DateType (optional — null allowed) ───────────
    df = df.withColumn("valid_to",   parse_date_any_format("valid_to"))

    # ── 3. price — strip ₹ → Decimal(10, 2) ──────────────────────────────
    df = df.withColumn("price", parse_price())

    # ── 4. currency — uppercase trim ──────────────────────────────────────
    df = df.withColumn("currency", upper(trim(col("currency"))))

    # ── 5. billing_cycle — normalise casing ───────────────────────────────
    df = df.withColumn("billing_cycle",
        when(upper(trim(col("billing_cycle"))) == "MONTHLY", "Monthly")
        .when(upper(trim(col("billing_cycle"))) == "ANNUAL",  "Annual")
        .otherwise(trim(col("billing_cycle")))
    )

    # ── 6. video_quality — normalise to SD / HD / 4K ─────────────────────
    df = df.withColumn("video_quality",
        when(upper(trim(col("video_quality"))).isin("4K", "UHD", "4K UHD"), "4K")
        .when(upper(trim(col("video_quality"))) == "HD",                     "HD")
        .when(upper(trim(col("video_quality"))) == "SD",                     "SD")
        .otherwise(upper(trim(col("video_quality"))))
    )

    # ── 7. max_screens → IntegerType ──────────────────────────────────────
    df = df.withColumn("max_screens",
        col("max_screens").cast(IntegerType()))

    # ── 8. trial_days → IntegerType, null → 0 ────────────────────────────
    df = df.withColumn("trial_days",
        coalesce(col("trial_days").cast(IntegerType()), lit(0)))

    # ── 9. is_active → BooleanType ────────────────────────────────────────
    df = df.withColumn("is_active", normalise_is_active())

    # ── 10. promo_code — uppercase trim, empty → null ─────────────────────
    df = df.withColumn("promo_code",
        when(
            col("promo_code").isNull() | (trim(col("promo_code")) == ""),
            None,
        )
        .otherwise(upper(trim(col("promo_code"))))
    )

    # ── 11. is_promo — derived boolean ────────────────────────────────────
    df = df.withColumn("is_promo",
        col("promo_code").isNotNull().cast(BooleanType()))

    # ── 12. plan_hash — MD5 of pure business fields only ─────────────────
    # processing_timestamp excluded — sequence_by, not a business descriptor
    # is_active excluded — handled by apply_as_deletes
    df = df.withColumn("plan_hash",
        md5(concat_ws("|",
            col("plan_name"),
            col("price").cast("string"),
            col("currency"),
            col("billing_cycle"),
            col("max_screens").cast("string"),
            col("video_quality"),
            col("trial_days").cast("string"),
            col("valid_from").cast("string"),
            col("valid_to").cast("string"),
            col("promo_code"),
        ))
    )

    # ── 13. Final select ──────────────────────────────────────────────────
    return df.select(
        "plan_id",
        "plan_name",
        "price",
        "currency",
        "billing_cycle",
        "max_screens",
        "video_quality",
        "trial_days",
        "is_active",
        "valid_from",
        "valid_to",
        "promo_code",
        "is_promo",
        "plan_hash",
        "processing_timestamp",
        "processing_date",
        "file_name",
    )


# =============================================================================
# GOLD  —  smil_dev_catalog.smil_gold_schema.pricing_plan_master
#
# SCD Type 2 — full history of pricing plans.
# sequence_by = processing_timestamp — notebook source time, correct for backfills
# plan_hash in track_history — new SCD2 row only on real business field changes
# except_column_list — audit columns not stored in Gold
# is_active drives deletion — visible via __END_AT only
# =============================================================================

dlt.create_streaming_table(
    name    = f"`{CATALOG}`.`{GOLD_SCHEMA}`.pricing_plan_master",
    comment = (
        "Pricing plan master. SCD Type 2. Full history. "
        "Single source of truth for plan pricing and promotions. "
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
    target             = f"`{CATALOG}`.`{GOLD_SCHEMA}`.pricing_plan_master",
    source             = f"`{CATALOG}`.`{SILVER_SCHEMA}`.pricing_plan_silver",
    keys               = ["plan_id"],
    sequence_by        = "processing_timestamp",
    stored_as_scd_type = 2,
    apply_as_deletes   = expr("is_active = false"),
    except_column_list = [
        "is_active",             # processed by apply_as_deletes — not stored
        "file_name",             # audit — Silver only
        "processing_date",       # audit — Silver only
        "processing_timestamp",  # audit — Silver only
    ],
    track_history_column_list = TRACK_HISTORY_COLS,
)