# REFINED layer → uk_insure_refined_<env>.silver
#
#   customers        SCD Type 2  (address / contact history)
#   policies         SCD Type 2  (every mid-term adjustment, cancellation, renewal)
#   claims           SCD Type 1  (latest position of each claim)
#   quarantine_*     rows that failed the rules, with the reason, never lost
#
# Expectations drop bad rows from silver; quarantine tables keep them for the data owners.

from pyspark import pipelines as dp
from pyspark.sql import functions as F

raw_catalog     = spark.conf.get("raw_catalog")
refined_catalog = spark.conf.get("refined_catalog")

silver = f"{refined_catalog}.silver"
bronze = f"{raw_catalog}.bronze"

# Lineage stays in bronze; drop() ignores columns that don't exist (e.g. no _rescued_data yet)
lineage_cols = ["_source_file", "_file_modified_at", "_ingested_at", "_rescued_data"]

rules = {
    "customers": {
        "customer_id_present": "customer_id IS NOT NULL",
        "plausible_age":       "date_of_birth BETWEEN DATE'1900-01-01' AND current_date() - INTERVAL 17 YEARS",
    },
    "policies": {
        "policy_id_present":   "policy_id IS NOT NULL",
        "customer_id_present": "customer_id IS NOT NULL",
        "positive_premium":    "annual_premium > 0",
        "valid_term":          "end_date > start_date",
        "known_product":       "product IN ('MOTOR', 'HOME', 'TRAVEL', 'PET')",
    },
    "claims": {
        "claim_id_present":    "claim_id IS NOT NULL",
        "loss_not_in_future":  "loss_date <= current_date()",
        "reported_after_loss": "reported_date >= loss_date",
        "paid_within_reserve": "paid_amount <= reserve_amount",
    },
}


def failed_rules(entity: str):
    """Array of rule names a row breaks — used to label quarantine rows."""
    return F.array_compact(F.array(*[
        F.when(F.expr(f"NOT coalesce({expr}, false)"), F.lit(name))
        for name, expr in rules[entity].items()
    ]))


def quarantine(entity: str):
    any_failure = " OR ".join(f"NOT coalesce({e}, false)" for e in rules[entity].values())
    return (
        spark.readStream.table(f"{bronze}.{entity}")
        .filter(any_failure)
        .withColumn("_failed_rules", failed_rules(entity))
        .withColumn("_quarantined_at", F.current_timestamp())
    )


# ── Clean change feeds (temporary — not published) ──────────────────────────────

@dp.temporary_view(name="customers_clean")
@dp.expect_all_or_drop(rules["customers"])
def customers_clean():
    return (
        spark.readStream.table(f"{bronze}.customers")
        .drop(*lineage_cols)
        .withColumn("email", F.lower(F.trim("email")))
        .withColumn("postcode_area", F.upper(F.trim("postcode_area")))
    )


@dp.temporary_view(name="policies_clean")
@dp.expect_all_or_drop(rules["policies"])
def policies_clean():
    return spark.readStream.table(f"{bronze}.policies").drop(*lineage_cols).withColumn("product", F.upper("product"))


@dp.temporary_view(name="claims_clean")
@dp.expect_all_or_drop(rules["claims"])
@dp.expect("reported_within_30_days", "datediff(reported_date, loss_date) <= 30")   # warn only: late notification
def claims_clean():
    return (
        spark.readStream.table(f"{bronze}.claims")
        .drop(*lineage_cols)
        .withColumn("notification_lag_days", F.datediff("reported_date", "loss_date"))
        .withColumn("incurred_amount", F.greatest("reserve_amount", "paid_amount"))
    )


# ── SCD tables ─────────────────────────────────────────────────────────────────


dp.create_streaming_table(name=f"{silver}.customers", comment="Customer master with full history (SCD2).")
dp.create_auto_cdc_flow(
    target=f"{silver}.customers",
    source="customers_clean",
    keys=["customer_id"],
    sequence_by=F.col("updated_at"),
    stored_as_scd_type=2,
    track_history_column_list=["email", "postcode_area", "region", "last_name"],
)

dp.create_streaming_table(name=f"{silver}.policies", comment="Policy history — every version (SCD2).")
dp.create_auto_cdc_flow(
    target=f"{silver}.policies",
    source="policies_clean",
    keys=["policy_id"],
    sequence_by=F.struct("version", "updated_at"),
    stored_as_scd_type=2,
)

dp.create_streaming_table(name=f"{silver}.claims", comment="Latest position of every claim (SCD1).")
dp.create_auto_cdc_flow(
    target=f"{silver}.claims",
    source="claims_clean",
    keys=["claim_id"],
    sequence_by=F.col("updated_at"),
    stored_as_scd_type=1,
)

# ── Quarantine ─────────────────────────────────────────────────────────────────

@dp.table(name=f"{silver}.quarantine_customers", comment="Customer rows rejected by refined rules.")
def quarantine_customers():
    return quarantine("customers")


@dp.table(name=f"{silver}.quarantine_policies", comment="Policy rows rejected by refined rules.")
def quarantine_policies():
    return quarantine("policies")


@dp.table(name=f"{silver}.quarantine_claims", comment="Claim rows rejected by refined rules.")
def quarantine_claims():
    return quarantine("claims")
