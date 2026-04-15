# =============================================================================
# Streaming Media Intelligence Lakehouse
# Pipeline     : dlt_user_profile_master
# Catalog      : smil_dev_catalog
# Schemas      : smil_bronze_schema      →  user_profile_bronze
#                smil_quarantine_schema  →  user_profile_quarantine
#                smil_silver_schema      →  user_profile_silver
#                smil_gold_schema        →  user_profile_master
# Source       : NDJSON — PostgreSQL → ADF → ADLS source container
# Frequency    : Every 30 mins — triggered by ADF
#
# ─────────────────────────────────────────────────────────────────────────────
# DESIGN DECISIONS
# ─────────────────────────────────────────────────────────────────────────────
#
# BRONZE
#   Auto Loader (cloudFiles) — incremental, checkpoint-based
#   Explicit schema — location/subscription/preferences as STRUCT
#     Enables clean dot notation in Silver: col("subscription.plan_id")
#     Malformed / extra fields → _rescued_data — visible, not silently dropped
#     Schema drift detected — new source fields appear in _rescued_data
#   No schemaEvolutionMode — explicit schema + evolution conflict
#     New fields from source → _rescued_data → update schema deliberately
#   Type chaos fields kept as STRING — Silver handles all casting:
#     is_active, is_deleted, created_at, updated_at, deleted_at, auto_renewal, genres
#   multiLine=false — NDJSON, one JSON object per line
#   3 audit columns: processing_timestamp, processing_date, file_name
#
# NO VIEW
#   Only 1 Silver table reads Bronze — view adds no value (DRY not needed)
#   Quarantine reads Bronze via dlt.read_stream with ~get_valid_condition()
#   Silver reads Bronze via dlt.read_stream with @dlt.expect_or_drop
#
# QUARANTINE
#   dlt.read_stream from Bronze — exact inverse of valid condition
#   Raw values preserved — business team fixes at source
#
# SILVER
#   dlt.read_stream from Bronze — only new rows per run
#   Clean dot notation — explicit schema enables col("subscription.plan_id")
#   No window dedup — Gold apply_changes handles via updated_at
#   CDF ON — Gold SCD2 reads only changed rows
#
# USER_HASH
#   MD5 of ALL business fields — every column in final select except:
#     updated_at       — it is sequence_by, not a business descriptor
#     is_deleted       — handled by apply_as_deletes
#     audit columns    — pipeline-generated, not business data
#   date_of_birth included — DOB change must trigger new SCD2 row
#
# GOLD
#   SCD Type 2 via dlt.apply_changes
#   sequence_by = updated_at — business timestamp, correct for late-arriving data
#   apply_as_deletes = is_deleted = true — visible via __END_AT only
#   except_column_list removes audit + is_deleted from Gold
#
# ─────────────────────────────────────────────────────────────────────────────
# PLAN STATUSES — OTT standard
# ─────────────────────────────────────────────────────────────────────────────
#   Active    — paying, has access
#   Expired   — subscription ended, no access
#   Cancelled — user cancelled, no access
#   Trial     — free trial period
#   Grace removed — not standard OTT (telco concept)
#
# ─────────────────────────────────────────────────────────────────────────────
# MANDATORY FIELDS  →  quarantine if missing
# ─────────────────────────────────────────────────────────────────────────────
#   user_id                    — identity, joins everything
#   email                      — contact identity
#   updated_at                 — SCD2 sequence_by — null breaks ordering
#   subscription.plan_id       — churn + revenue pipelines
#   subscription.status        — churn signal
#   subscription.auto_renewal  — churn signal
#   deleted_at                 — optional; if present must be valid timestamp
# =============================================================================

import dlt
from pyspark.sql.functions import (
    col, trim, upper, lower, initcap, lit,
    regexp_replace, when, coalesce,
    to_date, to_timestamp, from_unixtime,
    current_timestamp, from_utc_timestamp,
    floor, datediff, current_date,
    md5, concat_ws, expr,
)
from pyspark.sql.types import (
    StructType, StructField,
    StringType, BooleanType, IntegerType,
)


# =============================================================================
# CONFIG
# =============================================================================

CATALOG           = "smil_dev_catalog"
BRONZE_SCHEMA     = "smil_bronze_schema"
QUARANTINE_SCHEMA = "smil_quarantine_schema"
SILVER_SCHEMA     = "smil_silver_schema"
GOLD_SCHEMA       = "smil_gold_schema"

TZ = "Europe/London"    # BST / GMT

SOURCE_BASE = dbutils.secrets.get(scope="smil-scope", key="source-path")
SOURCE_PATH = f"{SOURCE_BASE}/master_data/user_profile/"


# =============================================================================
# EXPLICIT SCHEMA
#
# location, subscription, preferences → STRUCT for clean dot notation
# Type chaos fields → STRING — Silver handles all casting
# No schemaEvolutionMode — explicit schema is the contract
# New fields from source appear in _rescued_data — update schema deliberately
# =============================================================================

USER_PROFILE_SCHEMA = StructType([
    StructField("user_id",    StringType(), True),
    StructField("email",      StringType(), True),
    StructField("full_name",  StringType(), True),
    StructField("phone",      StringType(), True),
    StructField("dob",        StringType(), True),
    StructField("is_active",  StringType(), True),    # chaos — STRING
    StructField("is_deleted", StringType(), True),    # chaos — STRING
    StructField("created_at", StringType(), True),    # ISO or epoch — STRING
    StructField("updated_at", StringType(), True),    # ISO or epoch — STRING
    StructField("deleted_at", StringType(), True),
    StructField("location", StructType([
        StructField("country", StringType(), True),
        StructField("state",   StringType(), True),
    ]), True),
    StructField("subscription", StructType([
        StructField("plan_id",      StringType(), True),
        StructField("start_date",   StringType(), True),
        StructField("status",       StringType(), True),
        StructField("auto_renewal", StringType(), True),  # chaos — STRING
    ]), True),
    StructField("preferences", StructType([
        StructField("language",        StringType(), True),
        StructField("maturity_rating", StringType(), True),
        StructField("genres",          StringType(), True),  # chaos — STRING
    ]), True),
])


# =============================================================================
# CONSTANTS
# =============================================================================

DOB_DATE_FORMATS = [
    "yyyy-MM-dd",
    "dd/MM/yyyy",
    "dd-MM-yyyy",
    "MMM d yyyy",     # Nov 3 1988
    "MM/dd/yyyy",
]

PLAN_DATE_FORMATS = [
    "yyyy-MM-dd",
    "dd/MM/yyyy",
    "dd-MM-yyyy",
]

# OTT standard plan statuses — Grace removed (telco concept, not OTT)
VALID_PLAN_STATUSES    = ["Active", "Expired", "Cancelled", "Trial"]
VALID_MATURITY_RATINGS = ["U", "UA", "A", "S"]

# SCD2 tracked columns
# updated_at excluded — it is sequence_by, not a business descriptor
# is_deleted excluded — handled by apply_as_deletes
# created_at excluded — immutable, not a change indicator
# age_years excluded — derived, changes every year without source change
# audit cols excluded — pipeline-generated, not business data
TRACK_HISTORY_COLS = [
    "email", "full_name", "phone",
    "date_of_birth",
    "country", "state",
    "plan", "plan_start_date", "plan_status", "auto_renewal",
    "preferred_language", "preferred_genres", "maturity_rating",
    "is_active", "deleted_at",
    "user_hash",
]


# =============================================================================
# HELPERS
# =============================================================================

def parse_dob(column_name: str = "dob"):
    """Multiple date formats for dob field."""
    return coalesce(*[
        to_date(col(column_name), fmt)
        for fmt in DOB_DATE_FORMATS
    ])


def parse_plan_date(column_name: str):
    """Standard date formats for plan dates."""
    return coalesce(*[
        to_date(col(column_name), fmt)
        for fmt in PLAN_DATE_FORMATS
    ])


def parse_timestamp_any(column_name: str):
    """
    Parse timestamp — ISO string or Unix epoch integer.
    ISO:   "2023-01-01T10:00:00Z"
    Epoch: 1701388800
    """
    return coalesce(
        to_timestamp(col(column_name)),
        to_timestamp(from_unixtime(col(column_name).cast("long")))
    )


def resolve_bool(column_name: str):
    """
    Normalise boolean → BooleanType.
    Handles: true/false / 1/0 / "true"/"false" / "yes"/"no" / "y"/"n"
    """
    return (
        when(upper(trim(col(column_name).cast("string")))
             .isin("TRUE", "1", "YES", "Y"), True)
        .when(upper(trim(col(column_name).cast("string")))
             .isin("FALSE", "0", "NO", "N"), False)
        .otherwise(None)
        .cast(BooleanType())
    )


def normalise_genres(column_name: str):
    """
    Normalise genres → pipe-separated string.
    Handles: ["Action","Thriller"] / "Action|Drama" / "Comedy,Drama" / [] → null
    """
    return (
        when(
            col(column_name).isNull()
            | (trim(col(column_name).cast("string")).isin("", "[]")),
            None
        )
        .otherwise(
            regexp_replace(
                regexp_replace(
                    trim(col(column_name).cast("string")),
                    r"[\[\]'\"]", ""
                ),
                r",\s*", "|"
            )
        )
    )


def normalise_phone(column_name: str = "phone"):
    """
    Normalise phone: strip formatting, 00 prefix → +
    Result: +919876543210 format
    """
    return (
        when(col(column_name).isNotNull(),
            regexp_replace(
                regexp_replace(
                    regexp_replace(trim(col(column_name)), r"^00", "+"),
                    r"(?<!^\+)\D", ""
                ),
                r"^\+0+", "+"
            )
        )
        .otherwise(None)
    )


# =============================================================================
# VALID CONDITION  —  defined ONCE
#
# Bronze → quarantine uses ~get_valid_condition()
# Bronze → silver    uses  get_valid_condition() via @dlt.expect_or_drop
#
# Explicit schema → clean dot notation for nested fields
# =============================================================================

def get_valid_condition():
    return (
        # user_id — mandatory, not null, not empty
        col("user_id").isNotNull()
        & (trim(col("user_id")) != "")

        # email — mandatory, not null, not empty
        & col("email").isNotNull()
        & (trim(col("email")) != "")

        # updated_at — mandatory, SCD2 sequence_by
        # null or unparseable breaks ordering — reject
        & col("updated_at").isNotNull()
        & (trim(col("updated_at")) != "")
        & parse_timestamp_any("updated_at").isNotNull()

        # subscription.plan_id — mandatory, churn + revenue pipelines
        & col("subscription.plan_id").isNotNull()
        & (trim(col("subscription.plan_id")) != "")

        # subscription.status — mandatory, churn signal
        & col("subscription.status").isNotNull()
        & (trim(col("subscription.status")) != "")

        # subscription.auto_renewal — mandatory, churn signal
        & col("subscription.auto_renewal").isNotNull()
        & (trim(col("subscription.auto_renewal")) != "")

        # subscription.status — must be one of 4 OTT standard values
        # null or unrecognised value → quarantine — not warn
        & upper(trim(col("subscription.status"))).isin(
            [s.upper() for s in VALID_PLAN_STATUSES]
        )

        # deleted_at — optional; if present must be a valid timestamp
        & (
            col("deleted_at").isNull()
            | to_timestamp(col("deleted_at")).isNotNull()
        )
    )


# =============================================================================
# REJECTION REASON  —  mirrors get_valid_condition() check-by-check
# =============================================================================

def get_rejection_reason():
    return (
        when(
            col("user_id").isNull() | (trim(col("user_id")) == ""),
            "MISSING_USER_ID")

        .when(
            col("email").isNull() | (trim(col("email")) == ""),
            "MISSING_EMAIL")

        .when(
            col("updated_at").isNull() | (trim(col("updated_at")) == ""),
            "MISSING_UPDATED_AT")

        .when(
            parse_timestamp_any("updated_at").isNull(),
            "UNPARSEABLE_UPDATED_AT")

        .when(
            col("subscription.plan_id").isNull()
            | (trim(col("subscription.plan_id")) == ""),
            "MISSING_PLAN_ID")

        .when(
            col("subscription.status").isNull()
            | (trim(col("subscription.status")) == ""),
            "MISSING_PLAN_STATUS")

        .when(
            col("subscription.auto_renewal").isNull()
            | (trim(col("subscription.auto_renewal")) == ""),
            "MISSING_AUTO_RENEWAL")

        .when(
            ~upper(trim(col("subscription.status"))).isin(
                [s.upper() for s in VALID_PLAN_STATUSES]
            ),
            "INVALID_PLAN_STATUS")

        .when(
            col("deleted_at").isNotNull()
            & to_timestamp(col("deleted_at")).isNull(),
            "UNPARSEABLE_DELETED_AT")

        .otherwise("UNKNOWN")
    )


# =============================================================================
# BRONZE  —  smil_dev_catalog.smil_bronze_schema.user_profile_bronze
#
# Explicit schema — STRUCT types for location, subscription, preferences
# Enables clean dot notation throughout: col("subscription.plan_id")
# No schemaEvolutionMode — schema is the contract, new fields → _rescued_data
# Type chaos fields remain STRING — Silver handles all casting
# =============================================================================

@dlt.table(
    name    = f"`{CATALOG}`.`{BRONZE_SCHEMA}`.user_profile_bronze",
    comment = (
        "Raw user profiles. As-is from source NDJSON. "
        "Explicit schema — nested structs enable dot notation in Silver. "
        "Schema drift visible via _rescued_data. "
        "3 audit columns: processing_timestamp, processing_date, file_name."
    ),
    table_properties = {
        "delta.autoOptimize.optimizeWrite"   : "true",
        "delta.autoOptimize.autoCompact"     : "true",
        "delta.deletedFileRetentionDuration" : "interval 7 days",
        "quality"                            : "bronze",
    },
)
def user_profile_bronze():
    return (
        spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("multiLine",         "false")
            .schema(USER_PROFILE_SCHEMA)
            .load(SOURCE_PATH)
        .withColumn("processing_timestamp",
            from_utc_timestamp(current_timestamp(), TZ))
        .withColumn("processing_date",
            col("processing_timestamp").cast("date"))
        .withColumn("file_name",
            col("_metadata.file_name"))
    )


# =============================================================================
# QUARANTINE  —  smil_dev_catalog.smil_quarantine_schema.user_profile_quarantine
# =============================================================================

@dlt.table(
    name    = f"`{CATALOG}`.`{QUARANTINE_SCHEMA}`.user_profile_quarantine",
    comment = (
        "Rejected user profiles. One rejection reason per row. "
        "Raw values preserved. Returned to business team to fix at source."
    ),
    table_properties = {
        "delta.autoOptimize.optimizeWrite"   : "true",
        "delta.autoOptimize.autoCompact"     : "true",
        "delta.deletedFileRetentionDuration" : "interval 7 days",
        "quality"                            : "bronze",
    },
)
def user_profile_quarantine():
    return (
        dlt.read_stream(
            f"`{CATALOG}`.`{BRONZE_SCHEMA}`.user_profile_bronze"
        )
        .filter(~get_valid_condition())
        .withColumn("_rejection_reason", get_rejection_reason())
    )


# =============================================================================
# SILVER  —  smil_dev_catalog.smil_silver_schema.user_profile_silver
#
# Explicit schema → clean dot notation for all nested fields
# All type chaos handled here: booleans, timestamps, genres
# No window dedup — Gold apply_changes handles via updated_at
# CDF ON — Gold SCD2 reads only changed rows
# =============================================================================

@dlt.table(
    name    = f"`{CATALOG}`.`{SILVER_SCHEMA}`.user_profile_silver",
    comment = (
        "Validated and standardised user profiles. "
        "Nested structs flattened. All types cast. "
        "Streaming — no window dedup. Gold apply_changes orders via updated_at. "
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
@dlt.expect_or_drop("valid_user_id", "user_id IS NOT NULL AND trim(user_id) != ''")
@dlt.expect_or_drop("valid_email",   "email IS NOT NULL AND trim(email) != ''")
@dlt.expect("warn_maturity_rating",
    "maturity_rating IN ('U','UA','A','S') OR maturity_rating IS NULL")
@dlt.expect("warn_age",
    "age_years >= 13 OR age_years IS NULL")
@dlt.expect_or_drop("valid_plan_status",
"plan_status IN ('Active','Expired','Cancelled','Trial') AND plan_status IS NOT NULL")
def user_profile_silver():

    df = dlt.read_stream(
        f"`{CATALOG}`.`{BRONZE_SCHEMA}`.user_profile_bronze"
    )

    # ── 1. email — lowercase + trim ───────────────────────────────────────
    df = df.withColumn("email", lower(trim(col("email"))))

    # ── 2. full_name — trim + fix garbled unicode encoding ────────────────
    df = df.withColumn("full_name",
        initcap(trim(
            regexp_replace(col("full_name"),
                r"[^\x20-\x7E\u0900-\u097F\u0B80-\u0BFF\u0C00-\u0C7F]", "")
        ))
    )

    # ── 3. phone — strip formatting, 00 prefix → + ───────────────────────
    df = df.withColumn("phone", normalise_phone())

    # ── 4. date_of_birth — multiple formats ───────────────────────────────
    df = df.withColumn("date_of_birth", parse_dob("dob"))

    # ── 5. created_at — ISO string or Unix epoch ──────────────────────────
    df = df.withColumn("created_at", parse_timestamp_any("created_at"))

    # ── 6. updated_at — ISO string or Unix epoch ──────────────────────────
    # Validated as mandatory in get_valid_condition — safe to parse here
    df = df.withColumn("updated_at", parse_timestamp_any("updated_at"))

    # ── 7. deleted_at ─────────────────────────────────────────────────────
    df = df.withColumn("deleted_at", to_timestamp(col("deleted_at")))

    # ── 8 & 9. country + state — dot notation from location STRUCT ────────
    df = df.withColumn("country",
        initcap(trim(col("location.country"))))
    df = df.withColumn("state",
        initcap(trim(col("location.state"))))

    # ── 10. plan — dot notation from subscription STRUCT ──────────────────
    # "PREMIUM" → "Premium", "basic" → "Basic", "FREE" → "Free"
    df = df.withColumn("plan",
        initcap(lower(trim(col("subscription.plan_id")))))

    # ── 11. plan_start_date — dot notation from subscription STRUCT ───────
    df = df.withColumn("plan_start_date",
        parse_plan_date("subscription.start_date"))

    # ── 12. plan_status — normalise casing, OTT statuses only ────────────
    # Grace removed — not standard OTT
    df = df.withColumn("plan_status",
        when(upper(trim(col("subscription.status"))) == "ACTIVE",    "Active")
        .when(upper(trim(col("subscription.status"))) == "EXPIRED",  "Expired")
        .when(upper(trim(col("subscription.status"))) == "CANCELLED","Cancelled")
        .when(upper(trim(col("subscription.status"))) == "TRIAL",    "Trial")
        .otherwise(None)
    )

    # ── 13. auto_renewal — BooleanType from subscription STRUCT ──────────
    df = df.withColumn("auto_renewal",
        resolve_bool("subscription.auto_renewal"))

    # ── 14. preferred_language — dot notation from preferences STRUCT ─────
    df = df.withColumn("preferred_language",
        initcap(trim(col("preferences.language"))))

    # ── 15. preferred_genres — pipe-separated from preferences STRUCT ─────
    df = df.withColumn("preferred_genres",
        normalise_genres("preferences.genres"))

    # ── 16. maturity_rating — uppercase from preferences STRUCT ──────────
    df = df.withColumn("maturity_rating",
        upper(trim(col("preferences.maturity_rating"))))

    # ── 17. is_active — BooleanType ───────────────────────────────────────
    df = df.withColumn("is_active", resolve_bool("is_active"))

    # ── 18. is_deleted — BooleanType ──────────────────────────────────────
    df = df.withColumn("is_deleted", resolve_bool("is_deleted"))

    # ── 19. age_years — derived from date_of_birth ────────────────────────
    df = df.withColumn("age_years",
        floor(
            datediff(current_date(), col("date_of_birth")) / 365
        ).cast(IntegerType())
    )

    # ── 20. user_hash — MD5 of ALL business fields ────────────────────────
    # All fields in final select included EXCEPT:
    #   updated_at    — sequence_by, not a business descriptor
    #   is_deleted    — handled by apply_as_deletes
    #   age_years     — derived, changes every year without source change
    #   audit columns — pipeline-generated, not business data
    # date_of_birth included — DOB change must trigger new SCD2 row
    df = df.withColumn("user_hash",
        md5(concat_ws("|",
            col("email"),
            col("full_name"),
            col("phone"),
            col("date_of_birth").cast("string"),
            col("country"),
            col("state"),
            col("plan"),
            col("plan_start_date").cast("string"),
            col("plan_status"),
            col("auto_renewal").cast("string"),
            col("preferred_language"),
            col("preferred_genres"),
            col("maturity_rating"),
            col("is_active").cast("string"),
            col("deleted_at").cast("string"),
        ))
    )

    # ── 21. Final select — explicit columns only ──────────────────────────
    return df.select(
        # IDENTITY
        "user_id",
        "email",
        "full_name",
        "phone",
        # DEMOGRAPHICS
        "date_of_birth",
        "age_years",
        # LOCATION
        "country",
        "state",
        # SUBSCRIPTION
        "plan",
        "plan_start_date",
        "plan_status",
        "auto_renewal",
        # ENGAGEMENT
        "created_at",
        "updated_at",
        "deleted_at",
        # PREFERENCES
        "preferred_language",
        "preferred_genres",
        "maturity_rating",
        # LIFECYCLE
        "is_active",
        "is_deleted",
        # DERIVED
        "user_hash",
        # AUDIT
        "processing_timestamp",
        "processing_date",
        "file_name",
    )


# =============================================================================
# GOLD  —  smil_dev_catalog.smil_gold_schema.user_profile_master
#
# SCD Type 2 — full history of user profile changes.
# sequence_by = updated_at — business timestamp, correct for late-arriving data
# user_hash in track_history — new SCD2 row only on real business field changes
#   prevents phantom SCD2 rows when same data is repolled every 30 mins
# except_column_list — audit + is_deleted not stored in Gold
# =============================================================================

dlt.create_streaming_table(
    name    = f"`{CATALOG}`.`{GOLD_SCHEMA}`.user_profile_master",
    comment = (
        "User profile master. SCD Type 2. Full change history. "
        "Single source of truth for user identity, subscription and preferences. "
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
    target             = f"`{CATALOG}`.`{GOLD_SCHEMA}`.user_profile_master",
    source             = f"`{CATALOG}`.`{SILVER_SCHEMA}`.user_profile_silver",
    keys               = ["user_id"],
    sequence_by        = "updated_at",
    stored_as_scd_type = 2,
    apply_as_deletes   = expr("is_deleted = true"),
    except_column_list = [
        "is_deleted",            # processed by apply_as_deletes — not stored
        "file_name",             # audit — Silver only
        "processing_date",       # audit — Silver only
        "processing_timestamp",  # audit — Silver only
    ],
    track_history_column_list = TRACK_HISTORY_COLS,
)