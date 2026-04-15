# =============================================================================
# Streaming Media Intelligence Lakehouse
# Pipeline     : dlt_subscription_revenue
# Catalog      : smil_dev_catalog
# Schema       : smil_gold_schema → subscription_revenue
# Sources      : smil_gold_schema.user_profile_master   (SCD2 Gold)
#                smil_gold_schema.pricing_plan_master    (SCD2 Gold)
# Frequency    : Triggered — runs after user_profile and pricing_plan pipelines
#
# ─────────────────────────────────────────────────────────────────────────────
# DESIGN DECISIONS
# ─────────────────────────────────────────────────────────────────────────────
#
# NO BRONZE / SILVER
#   Both sources are already Gold quality — SCD2, typed, validated, clean
#   Gold → Gold derived table is the correct production pattern
#   Adding layers = empty complexity with zero transformation value
#
# ONE TABLE — subscription_revenue
#   Grain: plan_id × plan_name × billing_cycle × country
#   Pre-aggregated subscriber counts — single source of truth
#   Prevents metric divergence across teams (finance/product/marketing)
#   All downstream consumers — Power BI, data science — see same numbers
#
#   Revenue calculations intentionally excluded:
#     potential revenue = Power BI does in 2 minutes (active × plan_price)
#     actual revenue    = needs billing transactions source (out of scope)
#     plan_price kept as reference for Power BI measures
#
# SCD2 CURRENT RECORD FILTER
#   user_profile_master : __END_AT IS NULL → current user state only
#   pricing_plan_master : __END_AT IS NULL → current plan pricing only
#
# JOIN KEY
#   user_profile_master.plan  = "Premium" / "Basic"  (initcap normalised)
#   pricing_plan_master.plan_name = "Premium" / "Basic" (initcap normalised)
#   Left join — keeps all users even if plan not in pricing catalogue
#   Unmatched plan → plan_price null → warn via @dlt.expect
#
# SUBSCRIBER COUNTS
#   total_subscribers      all users on this plan × country
#   active_subscribers     plan_status = Active
#   trial_subscribers      plan_status = Trial
#   expired_subscribers    plan_status = Expired
#   cancelled_subscribers  plan_status = Cancelled
#   total = active + trial + expired + cancelled always
#
# ─────────────────────────────────────────────────────────────────────────────
# PIPELINE DEPENDENCIES
# ─────────────────────────────────────────────────────────────────────────────
#   Must run AFTER:
#     dlt_user_profile_master  → user_profile_master populated
#     dlt_pricing_plan_master  → pricing_plan_master populated
#
#   ADF ordering:
#     Task 1 : dlt_user_profile_master
#     Task 2 : dlt_pricing_plan_master
#     Task 3 : dlt_subscription_revenue (depends on Task 1 + Task 2)
#
# ─────────────────────────────────────────────────────────────────────────────
# POWER BI MEASURES (derived from this table)
# ─────────────────────────────────────────────────────────────────────────────
#   Potential MRR:
#     SUMX(subscription_revenue, [active_subscribers] * [plan_price])
#
#   Potential ARR:
#     [Potential MRR] * 12
#
#   Revenue at risk:
#     CALCULATE(SUMX(...), auto_renewal = false)
#     Note: auto_renewal available in user_profile_master for detail
# =============================================================================

import dlt
from pyspark.sql.functions import (
    col, when, count,
    from_utc_timestamp, current_timestamp,
)
from pyspark.sql.types import DecimalType


# =============================================================================
# CONFIG
# =============================================================================

CATALOG     = "smil_dev_catalog"
GOLD_SCHEMA = "smil_gold_schema"

TZ = "Europe/London"    # consistent with all other pipelines


# =============================================================================
# SUBSCRIPTION REVENUE
#
# Grain: plan_id × plan_name × billing_cycle × country
# =============================================================================

@dlt.table(
    name    = f"`{CATALOG}`.`{GOLD_SCHEMA}`.subscription_revenue",
    comment = (
        "Subscription revenue summary. "
        "Grain: plan_id × plan_name × billing_cycle × country. "
        "Pre-aggregated subscriber counts — single source of truth. "
        "Derived from user_profile_master JOIN pricing_plan_master. "
        "plan_price kept as reference for Power BI revenue measures."
    ),
    table_properties = {
        "delta.autoOptimize.optimizeWrite"   : "true",
        "delta.autoOptimize.autoCompact"     : "true",
        "delta.deletedFileRetentionDuration" : "interval 7 days",
        "quality"                            : "gold",
    },
    partition_cols = ["processing_date"],
)
@dlt.expect("warn_plan_matched",
    "plan_price IS NOT NULL")
def subscription_revenue():

    # ── Step 1 — Current users only ───────────────────────────────────────────
    # __END_AT IS NULL = current SCD2 record
    # is_active = True excludes soft deleted accounts
    users = (
        dlt.read(f"`{CATALOG}`.`{GOLD_SCHEMA}`.user_profile_master")
        .filter(col("__END_AT").isNull())
        .filter(col("is_active") == True)
        .select(
            "user_id",
            col("plan").alias("user_plan"),    # join key — "Premium" / "Basic"
            "plan_status",                     # Active / Trial / Expired / Cancelled
            "country",
        )
    )

    # ── Step 2 — Current plan pricing only ────────────────────────────────────
    # __END_AT IS NULL = current pricing record
    # Handles SCD2 price changes — always uses latest price
    plans = (
        dlt.read(f"`{CATALOG}`.`{GOLD_SCHEMA}`.pricing_plan_master")
        .filter(col("__END_AT").isNull())
        .select(
            "plan_id",                         # P001 / P002 — system key
            col("plan_name"),                  # Premium / Basic — join key
            col("price").cast(DecimalType(10, 2)).alias("plan_price"),
            "currency",
            "billing_cycle",
        )
    )

    # ── Step 3 — JOIN users × plans ───────────────────────────────────────────
    # user_profile_master.plan = pricing_plan_master.plan_name
    # Both normalised to initcap in their Silver layers
    # Left join — keeps all users even if plan not in pricing catalogue
    df = users.join(
        plans,
        on  = users["user_plan"] == plans["plan_name"],
        how = "left",
    )

    # ── Step 4 — Aggregate ────────────────────────────────────────────────────
    # Grain: plan_id × plan_name × billing_cycle × country
    df = (
        df.groupBy(
            "plan_id",
            "plan_name",
            "billing_cycle",
            "country",
            "plan_price",
            "currency",
        )
        .agg(
            # Total subscribers on this plan × country
            count("user_id")
                .alias("total_subscribers"),

            # Active — paying, has access
            count(
                when(col("plan_status") == "Active", col("user_id"))
            ).alias("active_subscribers"),

            # Trial — within free trial period
            count(
                when(col("plan_status") == "Trial", col("user_id"))
            ).alias("trial_subscribers"),

            # Expired — subscription ended, no access
            count(
                when(col("plan_status") == "Expired", col("user_id"))
            ).alias("expired_subscribers"),

            # Cancelled — user cancelled, no access
            count(
                when(col("plan_status") == "Cancelled", col("user_id"))
            ).alias("cancelled_subscribers"),
        )
    )

    # ── Step 5 — Add audit columns ────────────────────────────────────────────
    return (
        df
        .withColumn("processing_timestamp",
            from_utc_timestamp(current_timestamp(), TZ))
        .withColumn("processing_date",
            col("processing_timestamp").cast("date"))
        .select(
            # DIMENSIONS
            "plan_id",
            "plan_name",
            "billing_cycle",
            "country",
            # PRICING — reference for Power BI revenue measures
            "plan_price",
            "currency",
            # SUBSCRIBER COUNTS
            "total_subscribers",
            "active_subscribers",
            "trial_subscribers",
            "expired_subscribers",
            "cancelled_subscribers",
            # AUDIT
            "processing_timestamp",
            "processing_date",
        )
    )
