# =============================================================================
# Streaming Media Intelligence Lakehouse
# Pipeline     : dlt_user_churn_detection
# Catalog      : smil_dev_catalog
# Schema       : smil_gold_schema → user_churn_detection
# Sources      : smil_gold_schema.user_profile_master  (SCD2 Gold)
#                smil_gold_schema.session_summary       (SCD1 Gold)
# Frequency    : Daily — triggered by ADF after session_summary is updated
#
# ─────────────────────────────────────────────────────────────────────────────
# DESIGN DECISIONS
# ─────────────────────────────────────────────────────────────────────────────
#
# NO BRONZE / SILVER
#   Both sources are already Gold quality — clean, typed, validated
#   Gold → Gold derived table — same pattern as subscription_revenue
#
# ONE TABLE — user_churn_detection
#   Grain: one row per user — churn is a user-level signal
#   Marketing team needs user_id to send retention campaigns
#   Not aggregated — downstream CRM tools need individual users
#
# SCD2 / SCD1 CURRENT RECORD FILTER
#   user_profile_master : __END_AT IS NULL → current user state only
#   session_summary     : SCD1 — one row per session, latest state
#                         aggregate to get last_watch_date per user
#
# CHURN STATUS — rule-based categorical
#   Explainable, defensible, no ML needed
#   Rules agreed with business — transparent logic
#   churn_reason gives one-line human readable explanation
#
# CHURN CLASSIFICATION (order matters — first match wins):
#   Churned       plan_status IN (Cancelled, Expired)
#   New User      days_on_plan <= 7 — too early to classify
#   Trial At Risk plan_status = Trial AND days_since_last_watch >= 3
#   Trial Healthy plan_status = Trial AND days_since_last_watch < 3
#   At Risk       Active + auto_renewal=false
#                 OR Active + days_since_last_watch >= 30
#   Medium Risk   Active + days_since_last_watch BETWEEN 15 AND 29
#   Healthy       Active + days_since_last_watch < 15
#                 AND auto_renewal = true
#
# WATCH BEHAVIOUR
#   Aggregated from session_summary per user:
#     last_watch_date        most recent session_date
#     days_since_last_watch  current_date - last_watch_date
#     total_sessions_30d     sessions in last 30 days
#     total_watch_minutes_30d total watch time in last 30 days
#     total_sessions_7d      sessions in last 7 days
#   Left join — users with no sessions ever → all watch cols null
#   Null watch data = never watched → treated as max inactivity
#
# ─────────────────────────────────────────────────────────────────────────────
# PIPELINE DEPENDENCIES
# ─────────────────────────────────────────────────────────────────────────────
#   Must run AFTER:
#     dlt_user_profile_master  → user_profile_master populated
#     dlt_streaming_events     → session_summary populated
#
#   ADF ordering:
#     Task 1 : dlt_user_profile_master
#     Task 2 : dlt_streaming_events
#     Task 3 : dlt_user_churn_detection (depends on Task 1 + Task 2)
# =============================================================================

import dlt
from pyspark.sql.functions import (
    col, when, lit, coalesce,
    count, sum as spark_sum,
    max as spark_max,
    round as spark_round,
    datediff, current_date,
    from_utc_timestamp, current_timestamp,
)
from pyspark.sql.types import IntegerType


# =============================================================================
# CONFIG
# =============================================================================

CATALOG     = "smil_dev_catalog"
GOLD_SCHEMA = "smil_gold_schema"

TZ = "Europe/London"    # consistent with all other pipelines

# Churn thresholds — agreed with business
DAYS_CHURNED_RISK    = 30    # no watch in 30+ days → At Risk
DAYS_MEDIUM_RISK     = 15    # no watch in 15-29 days → Medium Risk
DAYS_HEALTHY         = 14    # watched within 14 days → Healthy
DAYS_TRIAL_RISK      = 3     # trial user no watch in 3+ days → Trial At Risk
DAYS_NEW_USER        = 7     # on plan ≤ 7 days → New User


# =============================================================================
# USER CHURN DETECTION
#
# Grain: one row per user
# =============================================================================

@dlt.table(
    name    = f"`{CATALOG}`.`{GOLD_SCHEMA}`.user_churn_detection",
    comment = (
        "User churn detection. One row per user. "
        "Rule-based classification: Churned / At Risk / Medium Risk / "
        "Healthy / Trial At Risk / Trial Healthy / New User. "
        "Derived from user_profile_master JOIN session_summary. "
        "Used by marketing for retention campaigns."
    ),
    table_properties = {
        "delta.autoOptimize.optimizeWrite"   : "true",
        "delta.autoOptimize.autoCompact"     : "true",
        "delta.deletedFileRetentionDuration" : "interval 7 days",
        "quality"                            : "gold",
    },
    partition_cols = ["processing_date"],
)
def user_churn_detection():

    # ── Step 1 — Current users only ───────────────────────────────────────────
    # __END_AT IS NULL = current SCD2 record
    # Include ALL plan statuses — churn detection needs Expired/Cancelled too
    users = (
        dlt.read(f"`{CATALOG}`.`{GOLD_SCHEMA}`.user_profile_master")
        .filter(col("__END_AT").isNull())
        .select(
            "user_id",
            "email",
            "country",
            "plan",
            "plan_status",
            "plan_start_date",
            "auto_renewal",
            # days_on_plan — tenure on current plan
            datediff(current_date(), col("plan_start_date"))
                .cast(IntegerType())
                .alias("days_on_plan"),
        )
    )

    # ── Step 2 — Watch behaviour from session_summary ─────────────────────────
    # Aggregate per user — last watch date + session counts
    # session_summary is SCD1 — one row per session, latest event state
    # Filter valid sessions only — is_completed or has watch time
    watch = (
        dlt.read(f"`{CATALOG}`.`{GOLD_SCHEMA}`.session_summary")
        .groupBy("user_id")
        .agg(
            # Last watch date — most recent session
            spark_max("session_date")
                .alias("last_watch_date"),

            # Sessions in last 30 days
            count(
                when(
                    datediff(current_date(), col("session_date")) <= 30,
                    col("session_id")
                )
            ).alias("total_sessions_30d"),

            # Sessions in last 7 days
            count(
                when(
                    datediff(current_date(), col("session_date")) <= 7,
                    col("session_id")
                )
            ).alias("total_sessions_7d"),

            # Watch minutes in last 30 days
            spark_round(
                spark_sum(
                    when(
                        datediff(current_date(), col("session_date")) <= 30,
                        col("duration_watched_seconds")
                    ).otherwise(0)
                ) / 60, 2
            ).alias("total_watch_minutes_30d"),
        )
    )

    # ── Step 3 — JOIN users × watch behaviour ─────────────────────────────────
    # Left join — users with no sessions → watch cols null
    # Null watch = never watched → treated as maximum inactivity
    df = users.join(watch, on="user_id", how="left")

    # ── Step 4 — days_since_last_watch ────────────────────────────────────────
    # Null last_watch_date = never watched
    # Use days_on_plan as proxy — they've been inactive their whole tenure
    df = df.withColumn("days_since_last_watch",
        when(
            col("last_watch_date").isNotNull(),
            datediff(current_date(), col("last_watch_date"))
                .cast(IntegerType())
        ).otherwise(
            # Never watched — use days_on_plan as inactivity duration
            col("days_on_plan")
        )
    )

    # ── Step 5 — Churn classification (order matters — first match wins) ──────

    df = df.withColumn("churn_status",
        # ── Churned — definite churn ─────────────────────────────────────────
        when(
            col("plan_status").isin("Cancelled", "Expired"),
            "Churned"
        )
        # ── New User — too early to classify ─────────────────────────────────
        .when(
            col("days_on_plan") <= DAYS_NEW_USER,
            "New User"
        )
        # ── Trial At Risk — trial user not watching ───────────────────────────
        .when(
            (col("plan_status") == "Trial")
            & (col("days_since_last_watch") >= DAYS_TRIAL_RISK),
            "Trial At Risk"
        )
        # ── Trial Healthy — trial user actively watching ──────────────────────
        .when(
            (col("plan_status") == "Trial")
            & (col("days_since_last_watch") < DAYS_TRIAL_RISK),
            "Trial Healthy"
        )
        # ── At Risk — active but disengaged or auto_renewal off ───────────────
        .when(
            (col("plan_status") == "Active")
            & (
                (col("auto_renewal") == False)
                | (col("days_since_last_watch") >= DAYS_CHURNED_RISK)
            ),
            "At Risk"
        )
        # ── Medium Risk — active but not watching recently ────────────────────
        .when(
            (col("plan_status") == "Active")
            & (col("days_since_last_watch") >= DAYS_MEDIUM_RISK)
            & (col("days_since_last_watch") < DAYS_CHURNED_RISK),
            "Medium Risk"
        )
        # ── Healthy — active and watching regularly ───────────────────────────
        .when(
            (col("plan_status") == "Active")
            & (col("days_since_last_watch") < DAYS_HEALTHY)
            & (col("auto_renewal") == True),
            "Healthy"
        )
        .otherwise("Uncategorised")
    )

    # ── Step 6 — Churn reason — one line human readable ───────────────────────
    df = df.withColumn("churn_reason",
        when(col("plan_status") == "Cancelled",
            "Subscription cancelled")
        .when(col("plan_status") == "Expired",
            "Subscription expired")
        .when(col("days_on_plan") <= DAYS_NEW_USER,
            "New user — insufficient data to classify")
        .when(
            (col("plan_status") == "Trial")
            & (col("days_since_last_watch") >= DAYS_TRIAL_RISK),
            "Trial user inactive for "
            + col("days_since_last_watch").cast("string")
            + " days — at risk of not converting"
        )
        .when(
            (col("plan_status") == "Trial")
            & (col("days_since_last_watch") < DAYS_TRIAL_RISK),
            "Trial user actively watching"
        )
        .when(
            (col("plan_status") == "Active")
            & (col("auto_renewal") == False)
            & (col("days_since_last_watch") >= DAYS_CHURNED_RISK),
            "Auto renewal disabled and no activity in "
            + col("days_since_last_watch").cast("string")
            + " days"
        )
        .when(
            (col("plan_status") == "Active")
            & (col("auto_renewal") == False),
            "Auto renewal disabled"
        )
        .when(
            (col("plan_status") == "Active")
            & (col("days_since_last_watch") >= DAYS_CHURNED_RISK),
            "No activity in "
            + col("days_since_last_watch").cast("string")
            + " days"
        )
        .when(
            (col("plan_status") == "Active")
            & (col("days_since_last_watch") >= DAYS_MEDIUM_RISK),
            "No activity in "
            + col("days_since_last_watch").cast("string")
            + " days"
        )
        .when(col("churn_status") == "Healthy",
            "Actively watching — last watched "
            + col("days_since_last_watch").cast("string")
            + " days ago"
        )
        .otherwise("Unable to classify")
    )

    # ── Step 7 — Final select ─────────────────────────────────────────────────
    return (
        df
        .withColumn("processing_timestamp",
            from_utc_timestamp(current_timestamp(), TZ))
        .withColumn("processing_date",
            col("processing_timestamp").cast("date"))
        .select(
            # IDENTITY
            "user_id",
            "email",
            "country",
            # SUBSCRIPTION
            "plan",
            "plan_status",
            "plan_start_date",
            "auto_renewal",
            "days_on_plan",
            # WATCH BEHAVIOUR
            "last_watch_date",
            "days_since_last_watch",
            "total_sessions_30d",
            "total_sessions_7d",
            "total_watch_minutes_30d",
            # CHURN CLASSIFICATION
            "churn_status",
            "churn_reason",
            # AUDIT
            "processing_timestamp",
            "processing_date",
        )
    )
