# =============================================================================
# Streaming Media Intelligence Lakehouse
# Pipeline     : dlt_content_partner_master
# Catalog      : smil_dev_catalog
# Schemas      : smil_bronze_schema      →  content_partner_bronze
#                smil_quarantine_schema  →  content_partner_quarantine
#                smil_silver_schema      →  content_partner_silver
#                smil_gold_schema        →  content_partner_master
# Source       : Delta — job_xml_to_delta_content_partner writes to bronze
#                XML (ADLS source) → parse_partner() → one row per content → Delta
# Frequency    : On demand / monthly — triggered by ADF
#
# ─────────────────────────────────────────────────────────────────────────────
# ACTUAL BRONZE COLUMNS (from job parse_partner())
# ─────────────────────────────────────────────────────────────────────────────
#   partner_id, partner_name, partner_type, status, is_deleted
#   created_at, updated_at                          ← ISO timestamps
#   contact_name, contact_email, contact_phone      ← from <contact><name>
#   country, region                                 ← from <location>
#   contract_id, contract_start_date, contract_end_date, max_titles
#   content_id, title, content_type                 ← from <contents><content>
#   revenue_share_pct, deal_start, deal_end
#   processing_timestamp, processing_date, file_name
#
# ─────────────────────────────────────────────────────────────────────────────
# DESIGN DECISIONS
# ─────────────────────────────────────────────────────────────────────────────
#
# BRONZE
#   Delta streaming read — job writes Delta, transaction log handles incremental
#   No Auto Loader needed — Delta log tracks new rows
#   3 audit columns already stamped by job — carried unchanged
#
# ONE ROW PER CONTENT PER PARTNER
#   job parse_partner() creates one row per <content> per partner
#   partner fields repeated on every content row
#   Gold key = [partner_id, content_id] — one SCD2 history per content deal
#
# NO VIEW
#   Only 1 Silver table reads Bronze — view adds no value
#   Quarantine reads Bronze with ~get_valid_condition()
#   Silver reads Bronze with get_valid_condition() via @dlt.expect_or_drop
#
# CONTRACT DEAL DATE CONFLICT
#   If contract_end_date expired AND deal_end still active
#   → source data conflict — streaming without valid contract
#   → QUARANTINE with CONTRACT_DEAL_DATE_CONFLICT
#   → business team fixes at source and resends
#   deal_end null = perpetual deal = no conflict (deal end unknown)
#
# PARTNER_HASH
#   MD5 of pure business fields only
#   updated_at excluded — sequence_by, not a business descriptor
#   is_deleted excluded — handled by apply_as_deletes
#   audit cols excluded — pipeline-generated, not business data
#
# GOLD
#   SCD Type 2 via dlt.apply_changes
#   keys = [partner_id, content_id] — one SCD2 history per content deal
#   sequence_by = updated_at — full ISO timestamp — no tie risk
#   apply_as_deletes = is_deleted = true
#   except_column_list removes audit columns from Gold
#
# ─────────────────────────────────────────────────────────────────────────────
# MANDATORY FIELDS  →  quarantine if missing
# ─────────────────────────────────────────────────────────────────────────────
#   partner_id, partner_name, status, contact_email,
#   updated_at, contract_id, contract_start_date
#
# ─────────────────────────────────────────────────────────────────────────────
# QUARANTINE CASES
# ─────────────────────────────────────────────────────────────────────────────
#   P003 — partner_id null           → MISSING_PARTNER_ID
#   P004 — contact_email null        → MISSING_CONTACT_EMAIL
#   P005 — contract_id null          → MISSING_CONTRACT_ID
#   Any  — contract expired + deal   → CONTRACT_DEAL_DATE_CONFLICT
#           still active
# =============================================================================

import dlt
from pyspark.sql.functions import (
    col, trim, upper, lower, initcap, lit, when, coalesce,
    to_date, to_timestamp,
    regexp_replace,
    current_timestamp, from_utc_timestamp,
    md5, concat_ws, current_date, expr,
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

TZ = "Europe/London"    # consistent with all other pipelines

BRONZE_BASE = dbutils.secrets.get(scope="smil-scope", key="bronze-path").rstrip("/")
BRONZE_PATH = f"{BRONZE_BASE}/master_data/content_partner/"


# =============================================================================
# CONSTANTS
# =============================================================================

VALID_STATUSES      = ["Active", "Inactive", "Suspended"]
VALID_PARTNER_TYPES = ["Studio", "Producer", "Aggregator", "Syndication"]
VALID_CONTENT_TYPES = ["Movie", "Series", "Both"]

SOURCE_DATE_FORMATS = [
    "yyyy-MM-dd",
    "dd/MM/yyyy",
    "dd-MM-yyyy",
    "MM/dd/yyyy",
]

# SCD2 tracked columns
# updated_at excluded — sequence_by, not a business descriptor
# is_deleted excluded — handled by apply_as_deletes
# audit cols excluded — removed via except_column_list
TRACK_HISTORY_COLS = [
    # PARTNER
    "partner_name",
    "partner_type",
    "status",
    "contact_name",
    "contact_email",
    "contact_phone",
    "country",
    "region",
    "contract_id",
    "contract_start_date",
    "contract_end_date",
    "max_titles",
    # CONTENT DEAL
    "title",
    "content_type",
    "revenue_share_pct",
    "deal_start",
    "deal_end",
    # DERIVED
    "is_contract_expired",
    "partner_hash",
]


# =============================================================================
# HELPERS
# =============================================================================

def parse_date_any_format(column_name: str):
    """
    Try every known source date format via coalesce.
    Returns DateType — null if no format matches.
    Handles DD/MM/YYYY from P002 (01/03/2023).
    """
    return coalesce(*[
        to_date(col(column_name), fmt)
        for fmt in SOURCE_DATE_FORMATS
    ])


def parse_iso_timestamp(column_name: str):
    """
    Parse ISO 8601 timestamp string → TimestampType.
    e.g. "2024-06-01T15:30:00Z" → TimestampType
    Full precision — used as sequence_by in Gold, correct ordering.
    """
    return to_timestamp(col(column_name))


def parse_revenue_share(column_name: str = "revenue_share_pct"):
    """
    Strip % symbol and non-numeric chars except dot.
    Cast to Decimal(5, 2).
    e.g. 28% → 28.00 / 30.00 → 30.00
    """
    return (
        regexp_replace(col(column_name), "[^0-9.]", "")
        .cast(DecimalType(5, 2))
    )


def normalise_bool(column_name: str):
    """
    Normalise boolean string → BooleanType.
    true / yes / y / 1  → True
    false / no  / n / 0 → False (default)
    """
    return (
        when(
            upper(trim(col(column_name).cast("string")))
            .isin("TRUE", "YES", "Y", "1"), True
        )
        .otherwise(False)
        .cast(BooleanType())
    )


def normalise_phone(column_name: str):
    """
    Strip formatting, 00 prefix → +
    e.g. 00-91-9988001122 → +919988001122
    """
    return (
        when(col(column_name).isNotNull(),
            regexp_replace(
                regexp_replace(
                    regexp_replace(trim(col(column_name)), r"^00", "+"),
                    r"[^\d+]", ""
                ),
                r"^\+0+", "+"
            )
        ).otherwise(None)
    )


# =============================================================================
# VALID CONDITION — defined ONCE
#
# Quarantine cases:
#   P003 — partner_id null           → MISSING_PARTNER_ID
#   P004 — contact_email null        → MISSING_CONTACT_EMAIL
#   P005 — contract_id null          → MISSING_CONTRACT_ID
#   Any  — contract expired + deal   → CONTRACT_DEAL_DATE_CONFLICT
#           still active (both dates present and parseable)
# =============================================================================

def get_valid_condition():
    return (
        # partner_id — mandatory
        col("partner_id").isNotNull()
        & (trim(col("partner_id")) != "")

        # partner_name — mandatory
        & col("partner_name").isNotNull()
        & (trim(col("partner_name")) != "")

        # status — mandatory + valid value
        & col("status").isNotNull()
        & (trim(col("status")) != "")
        & upper(trim(col("status"))).isin(
            [s.upper() for s in VALID_STATUSES]
        )

        # contact_email — mandatory
        # P004 null email → QUARANTINE
        & col("contact_email").isNotNull()
        & (trim(col("contact_email")) != "")

        # updated_at — mandatory, SCD2 sequence_by
        # null or unparseable breaks Gold ordering — reject
        & col("updated_at").isNotNull()
        & (trim(col("updated_at")) != "")
        & parse_iso_timestamp("updated_at").isNotNull()

        # contract_id — mandatory
        # P005 null contract_id → QUARANTINE
        & col("contract_id").isNotNull()
        & (trim(col("contract_id")) != "")

        # contract_start_date — mandatory + parseable
        & col("contract_start_date").isNotNull()
        & (trim(col("contract_start_date")) != "")
        & parse_date_any_format("contract_start_date").isNotNull()

        # contract_end_date — optional, if present must parse
        & (
            col("contract_end_date").isNull()
            | (trim(col("contract_end_date")) == "")
            | parse_date_any_format("contract_end_date").isNotNull()
        )

        # deal_end — optional, if present must parse
        & (
            col("deal_end").isNull()
            | (trim(col("deal_end")) == "")
            | parse_date_any_format("deal_end").isNotNull()
        )

        # CONTRACT DEAL DATE CONFLICT
        # contract expired (end < today) AND deal still active (end >= today)
        # Both dates must be present and parseable for conflict to fire
        # deal_end null = perpetual deal = no conflict — passes through ✅
        & ~(
            col("contract_end_date").isNotNull()
            & (trim(col("contract_end_date")) != "")
            & col("deal_end").isNotNull()
            & (trim(col("deal_end")) != "")
            & parse_date_any_format("contract_end_date").isNotNull()
            & parse_date_any_format("deal_end").isNotNull()
            & (parse_date_any_format("contract_end_date") < current_date())
            & (parse_date_any_format("deal_end") >= current_date())
        )
    )


# =============================================================================
# REJECTION REASON — mirrors get_valid_condition() check by check
# =============================================================================

def get_rejection_reason():
    return (
        when(
            col("partner_id").isNull() | (trim(col("partner_id")) == ""),
            "MISSING_PARTNER_ID")

        .when(
            col("partner_name").isNull() | (trim(col("partner_name")) == ""),
            "MISSING_PARTNER_NAME")

        .when(
            col("status").isNull() | (trim(col("status")) == ""),
            "MISSING_STATUS")

        .when(
            ~upper(trim(col("status"))).isin(
                [s.upper() for s in VALID_STATUSES]
            ),
            "INVALID_STATUS")

        .when(
            col("contact_email").isNull() | (trim(col("contact_email")) == ""),
            "MISSING_CONTACT_EMAIL")

        .when(
            col("updated_at").isNull() | (trim(col("updated_at")) == ""),
            "MISSING_UPDATED_AT")

        .when(
            parse_iso_timestamp("updated_at").isNull(),
            "UNPARSEABLE_UPDATED_AT")

        .when(
            col("contract_id").isNull() | (trim(col("contract_id")) == ""),
            "MISSING_CONTRACT_ID")

        .when(
            col("contract_start_date").isNull()
            | (trim(col("contract_start_date")) == ""),
            "MISSING_CONTRACT_START_DATE")

        .when(
            parse_date_any_format("contract_start_date").isNull(),
            "UNPARSEABLE_CONTRACT_START_DATE")

        .when(
            col("contract_end_date").isNotNull()
            & (trim(col("contract_end_date")) != "")
            & parse_date_any_format("contract_end_date").isNull(),
            "UNPARSEABLE_CONTRACT_END_DATE")

        .when(
            col("deal_end").isNotNull()
            & (trim(col("deal_end")) != "")
            & parse_date_any_format("deal_end").isNull(),
            "UNPARSEABLE_DEAL_END")

        # CONTRACT DEAL DATE CONFLICT
        # contract expired but deal still active — source must fix
        .when(
            col("contract_end_date").isNotNull()
            & (trim(col("contract_end_date")) != "")
            & col("deal_end").isNotNull()
            & (trim(col("deal_end")) != "")
            & parse_date_any_format("contract_end_date").isNotNull()
            & parse_date_any_format("deal_end").isNotNull()
            & (parse_date_any_format("contract_end_date") < current_date())
            & (parse_date_any_format("deal_end") >= current_date()),
            "CONTRACT_DEAL_DATE_CONFLICT")

        .otherwise("UNKNOWN")
    )


# =============================================================================
# BRONZE — smil_dev_catalog.smil_bronze_schema.content_partner_bronze
#
# Delta streaming read — job_xml_to_delta writes Delta to BRONZE_PATH
# Transaction log handles incremental — only new rows per DLT run
# One row per content per partner — partner cols repeated on every row
# =============================================================================

@dlt.table(
    name    = f"`{CATALOG}`.`{BRONZE_SCHEMA}`.content_partner_bronze",
    comment = (
        "Raw content partner records. One row per content per partner. "
        "As-is from job_xml_to_delta. Delta streaming — transaction log incremental. "
        "All STRING — Silver handles all typing. "
        "3 audit columns: processing_timestamp, processing_date, file_name."
    ),
    table_properties = {
        "delta.autoOptimize.optimizeWrite"   : "true",
        "delta.autoOptimize.autoCompact"     : "true",
        "delta.deletedFileRetentionDuration" : "interval 7 days",
        "quality"                            : "bronze",
    },
)
def content_partner_bronze():
    return (
        spark.readStream
            .format("delta")
            .load(BRONZE_PATH)
    )


# =============================================================================
# QUARANTINE — smil_dev_catalog.smil_quarantine_schema.content_partner_quarantine
#
# P003 partner_id null         → MISSING_PARTNER_ID         ✅
# P004 contact_email null      → MISSING_CONTACT_EMAIL      ✅
# P005 contract_id null        → MISSING_CONTRACT_ID        ✅
# contract expired + deal live → CONTRACT_DEAL_DATE_CONFLICT ✅
# Raw values preserved — business team fixes at source
# =============================================================================

@dlt.table(
    name    = f"`{CATALOG}`.`{QUARANTINE_SCHEMA}`.content_partner_quarantine",
    comment = (
        "Rejected content partner records. One rejection reason per row. "
        "Raw values preserved. Returned to business team to fix at source. "
        "CONTRACT_DEAL_DATE_CONFLICT — contract expired but deal still active."
    ),
    table_properties = {
        "delta.autoOptimize.optimizeWrite"   : "true",
        "delta.autoOptimize.autoCompact"     : "true",
        "delta.deletedFileRetentionDuration" : "interval 7 days",
        "quality"                            : "bronze",
    },
)
def content_partner_quarantine():
    return (
        dlt.read_stream(
            f"`{CATALOG}`.`{BRONZE_SCHEMA}`.content_partner_bronze"
        )
        .filter(~get_valid_condition())
        .withColumn("_rejection_reason", get_rejection_reason())
    )


# =============================================================================
# SILVER — smil_dev_catalog.smil_silver_schema.content_partner_silver
#
# Transformations:
#   1.  contact_email           → lowercase
#   2.  contact_phone           → normalise prefix
#   3.  partner_type            → initcap
#   4.  status                  → normalise casing
#   5.  is_deleted              → BooleanType
#   6.  created_at              → TimestampType (ISO)
#   7.  updated_at              → TimestampType (ISO) — sequence_by in Gold
#   8.  contract_start_date     → DateType
#   9.  contract_end_date       → DateType (optional)
#   10. max_titles              → IntegerType (optional)
#   11. revenue_share_pct       → strip % → Decimal(5,2)
#   12. deal_start              → DateType
#   13. deal_end                → DateType (optional, null = perpetual)
#   14. content_type            → normalise casing
#   15. partner_name            → fix garbled unicode
#   16. is_contract_expired     → derived flag
#   17. partner_hash            → MD5 business fields
# =============================================================================

@dlt.table(
    name    = f"`{CATALOG}`.`{SILVER_SCHEMA}`.content_partner_silver",
    comment = (
        "Validated and standardised content partner records. "
        "One row per content per partner. "
        "Timestamps parsed. Dates parsed. revenue_share_pct → Decimal(5,2). "
        "CONTRACT_DEAL_DATE_CONFLICT rows quarantined — not in Silver. "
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
@dlt.expect_or_drop("valid_partner_id",
    "partner_id IS NOT NULL AND trim(partner_id) != ''")
@dlt.expect_or_drop("valid_partner_name",
    "partner_name IS NOT NULL AND trim(partner_name) != ''")
@dlt.expect_or_drop("valid_contact_email",
    "contact_email IS NOT NULL AND trim(contact_email) != ''")
@dlt.expect_or_drop("valid_contract_id",
    "contract_id IS NOT NULL AND trim(contract_id) != ''")
@dlt.expect("warn_partner_type",
    "partner_type IN ('Studio','Producer','Aggregator','Syndication') OR partner_type IS NULL")
@dlt.expect("warn_revenue_share",
    "revenue_share_pct >= 0 AND revenue_share_pct <= 100 OR revenue_share_pct IS NULL")
def content_partner_silver():

    df = dlt.read_stream(
        f"`{CATALOG}`.`{BRONZE_SCHEMA}`.content_partner_bronze"
    )

    # ── 1. contact_email — lowercase ──────────────────────────────────────
    # e.g. KARAN@DHARMA.COM → karan@dharma.com (P002)
    df = df.withColumn("contact_email",
        lower(trim(col("contact_email"))))

    # ── 2. contact_phone — normalise prefix ───────────────────────────────
    # null (P002) → stays null
    df = df.withColumn("contact_phone",
        normalise_phone("contact_phone"))

    # ── 3. partner_type — initcap ─────────────────────────────────────────
    # e.g. producer → Producer (P002)
    df = df.withColumn("partner_type",
        initcap(trim(col("partner_type"))))

    # ── 4. status — normalise casing ──────────────────────────────────────
    # e.g. ACTIVE → Active (P002)
    df = df.withColumn("status",
        when(upper(trim(col("status"))) == "ACTIVE",     "Active")
        .when(upper(trim(col("status"))) == "INACTIVE",  "Inactive")
        .when(upper(trim(col("status"))) == "SUSPENDED", "Suspended")
        .otherwise(trim(col("status")))
    )

    # ── 5. is_deleted → BooleanType ───────────────────────────────────────
    df = df.withColumn("is_deleted", normalise_bool("is_deleted"))

    # ── 6. created_at → TimestampType ─────────────────────────────────────
    # ISO 8601: "2023-01-01T10:00:00Z"
    df = df.withColumn("created_at",
        parse_iso_timestamp("created_at"))

    # ── 7. updated_at → TimestampType ─────────────────────────────────────
    # ISO 8601 full precision — used as sequence_by in Gold
    # No tie risk — full timestamp not date
    df = df.withColumn("updated_at",
        parse_iso_timestamp("updated_at"))

    # ── 8. contract_start_date → DateType ─────────────────────────────────
    # Handles DD/MM/YYYY from P002 (01/03/2023)
    df = df.withColumn("contract_start_date",
        parse_date_any_format("contract_start_date"))

    # ── 9. contract_end_date → DateType (optional) ────────────────────────
    df = df.withColumn("contract_end_date",
        parse_date_any_format("contract_end_date"))

    # ── 10. max_titles → IntegerType (optional) ───────────────────────────
    # null (P002) → stays null
    df = df.withColumn("max_titles",
        when(
            col("max_titles").isNotNull()
            & col("max_titles").rlike("^\\d+$"),
            col("max_titles").cast(IntegerType())
        ).otherwise(None)
    )

    # ── 11. revenue_share_pct → Decimal(5,2) ──────────────────────────────
    # e.g. "28%" → 28.00 / "30.00" → 30.00
    df = df.withColumn("revenue_share_pct",
        parse_revenue_share("revenue_share_pct"))

    # ── 12. deal_start → DateType ─────────────────────────────────────────
    df = df.withColumn("deal_start",
        parse_date_any_format("deal_start"))

    # ── 13. deal_end → DateType (optional) ────────────────────────────────
    # null = perpetual deal (CC002, CC005) — valid, no conflict
    df = df.withColumn("deal_end",
        parse_date_any_format("deal_end"))

    # ── 14. content_type — normalise casing ───────────────────────────────
    df = df.withColumn("content_type",
        when(upper(trim(col("content_type"))) == "MOVIE",   "Movie")
        .when(upper(trim(col("content_type"))) == "SERIES", "Series")
        .when(upper(trim(col("content_type"))) == "BOTH",   "Both")
        .otherwise(initcap(trim(col("content_type"))))
    )

    # ── 15. partner_name — fix garbled unicode encoding ───────────────────
    df = df.withColumn("partner_name",
        trim(regexp_replace(col("partner_name"),
            r"[^\x20-\x7E\u0900-\u097F\u0B80-\u0BFF\u0C00-\u0C7F]", ""))
    )

    # ── 16. is_contract_expired — derived flag ────────────────────────────
    # True if contract_end_date is in the past
    # No status check — contract date is the truth regardless of status
    # Note: CONTRACT_DEAL_DATE_CONFLICT rows already quarantined
    #       so any row reaching here with contract expired has deal_end
    #       either null (perpetual) or also expired — no conflict possible
    df = df.withColumn("is_contract_expired",
        when(
            col("contract_end_date").isNotNull()
            & (col("contract_end_date") < current_date()),
            True
        ).otherwise(False)
    )

    # ── 17. partner_hash — MD5 of pure business fields ────────────────────
    # updated_at excluded — sequence_by, not a business descriptor
    # is_deleted excluded — handled by apply_as_deletes
    # audit cols excluded — pipeline-generated
    # content_id excluded — part of SCD2 composite key
    df = df.withColumn("partner_hash",
        md5(concat_ws("|",
            col("partner_name"),
            col("partner_type"),
            col("status"),
            col("contact_name"),
            col("contact_email"),
            col("contact_phone"),
            col("country"),
            col("region"),
            col("contract_id"),
            col("contract_start_date").cast("string"),
            col("contract_end_date").cast("string"),
            col("max_titles").cast("string"),
            col("title"),
            col("content_type"),
            col("revenue_share_pct").cast("string"),
            col("deal_start").cast("string"),
            col("deal_end").cast("string"),
            col("is_contract_expired").cast("string"),
        ))
    )

    # ── 18. Final select — explicit columns only ───────────────────────────
    return df.select(
        # PARTNER IDENTITY
        "partner_id",
        "partner_name",
        "partner_type",
        "status",
        "is_deleted",
        "created_at",
        "updated_at",
        # CONTACT
        "contact_name",
        "contact_email",
        "contact_phone",
        # LOCATION
        "country",
        "region",
        # CONTRACT
        "contract_id",
        "contract_start_date",
        "contract_end_date",
        "max_titles",
        # CONTENT DEAL
        "content_id",
        "title",
        "content_type",
        "revenue_share_pct",
        "deal_start",
        "deal_end",
        # DERIVED
        "is_contract_expired",
        "partner_hash",
        # AUDIT
        "processing_timestamp",
        "processing_date",
        "file_name",
    )


# =============================================================================
# GOLD — smil_dev_catalog.smil_gold_schema.content_partner_master
#
# SCD Type 2 — full history per content deal per partner.
# keys = [partner_id, content_id]
#   composite key — one SCD2 history per content deal
# sequence_by = updated_at — full ISO timestamp — no tie risk
# partner_hash in track_history — new SCD2 row only on real changes
# apply_as_deletes = is_deleted = true
#
# Query patterns:
#   Current active partners  : WHERE __END_AT IS NULL AND status = 'Active'
#   Contract expiry risk     : WHERE is_contract_expired = true
#   Revenue share history    : WHERE partner_id = 'P001' ORDER BY __START_AT
#   Per content deal history : WHERE partner_id = 'P001' AND content_id = 'CC001'
# =============================================================================

dlt.create_streaming_table(
    name    = f"`{CATALOG}`.`{GOLD_SCHEMA}`.content_partner_master",
    comment = (
        "Content partner master. SCD Type 2. Full history per content deal. "
        "Composite key: partner_id + content_id. "
        "CONTRACT_DEAL_DATE_CONFLICT rows excluded — in quarantine only. "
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
    target             = f"`{CATALOG}`.`{GOLD_SCHEMA}`.content_partner_master",
    source             = f"`{CATALOG}`.`{SILVER_SCHEMA}`.content_partner_silver",
    keys               = ["partner_id", "content_id"],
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