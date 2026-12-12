# CONSUMPTION layer → uk_insure_consumption_<env>.marts
#
# Materialized views: always consistent with refined, recomputed incrementally where possible.
# Late claims (loss weeks before report) automatically correct past months on the next run.

from pyspark import pipelines as dp
from pyspark.sql import functions as F

refined_catalog     = spark.conf.get("refined_catalog")
consumption_catalog = spark.conf.get("consumption_catalog")

silver = f"{refined_catalog}.silver"
marts  = f"{consumption_catalog}.marts"


def current(table: str):
    """Current version of an SCD2 table."""
    return spark.read.table(f"{silver}.{table}").filter(F.col("__END_AT").isNull())


@dp.materialized_view(name=f"{marts}.policy_book", comment="In-force book: active policies and written premium by product and region.")
def policy_book():
    return (
        current("policies").filter("status = 'ACTIVE'")
        .join(current("customers").select("customer_id", "region"), "customer_id", "left")
        .groupBy("product", F.coalesce("region", F.lit("Unknown")).alias("region"))
        .agg(
            F.countDistinct("policy_id").alias("active_policies"),
            F.round(F.sum("annual_premium"), 2).alias("written_premium"),
            F.round(F.avg("annual_premium"), 2).alias("avg_premium"),
        )
    )


@dp.materialized_view(name=f"{marts}.claims_monthly", comment="Claim counts and incurred cost by loss month, product and claim type.")
def claims_monthly():
    pol = current("policies").select("policy_id", "product")
    return (
        spark.read.table(f"{silver}.claims")
        .join(pol, "policy_id", "left")
        .withColumn("loss_month", F.date_trunc("month", "loss_date").cast("date"))
        .groupBy("loss_month", "product", "claim_type")
        .agg(
            F.countDistinct("claim_id").alias("claims"),
            F.round(F.sum("incurred_amount"), 2).alias("incurred"),
            F.round(F.sum("paid_amount"), 2).alias("paid"),
            F.round(F.avg("notification_lag_days"), 1).alias("avg_notification_lag_days"),
        )
    )


@dp.materialized_view(name=f"{marts}.loss_ratio_by_product", comment="Loss ratio = incurred claims / written premium, by product.")
def loss_ratio_by_product():
    premium = (
        current("policies").groupBy("product")
        .agg(F.sum("annual_premium").alias("written_premium"))
    )
    incurred = (
        spark.read.table(f"{silver}.claims")
        .join(current("policies").select("policy_id", "product"), "policy_id")
        .filter("status <> 'DECLINED'")
        .groupBy("product")
        .agg(F.sum("incurred_amount").alias("incurred"))
    )
    return (
        premium.join(incurred, "product", "left")
        .fillna({"incurred": 0.0})
        .withColumn("loss_ratio_pct", F.round(F.col("incurred") / F.col("written_premium") * 100, 1))
        .select("product", F.round("written_premium", 2).alias("written_premium"),
                F.round("incurred", 2).alias("incurred"), "loss_ratio_pct")
    )


@dp.materialized_view(name=f"{marts}.customer_360", comment="One row per customer: holdings, premium and claims history.")
def customer_360():
    pols = current("policies")
    clm = spark.read.table(f"{silver}.claims").join(pols.select("policy_id", "customer_id"), "policy_id")
    return (
        current("customers")
        .select("customer_id", "first_name", "last_name", "region", "postcode_area")
        .join(
            pols.groupBy("customer_id").agg(
                F.countDistinct("policy_id").alias("policies"),
                F.collect_set("product").alias("products"),
                F.round(F.sum(F.when(F.col("status") == "ACTIVE", F.col("annual_premium"))), 2).alias("active_premium"),
            ), "customer_id", "left")
        .join(
            clm.groupBy("customer_id").agg(
                F.countDistinct("claim_id").alias("claims"),
                F.round(F.sum("incurred_amount"), 2).alias("total_incurred"),
            ), "customer_id", "left")
        .fillna({"policies": 0, "claims": 0, "total_incurred": 0.0})
    )


@dp.materialized_view(name=f"{marts}.data_quality_summary", comment="Rows quarantined in refined, by entity and rule.")
def data_quality_summary():
    frames = [
        spark.read.table(f"{silver}.quarantine_{e}")
        .select(F.lit(e).alias("entity"), F.explode("_failed_rules").alias("rule"), "_quarantined_at")
        for e in ["customers", "policies", "claims"]
    ]
    unioned = frames[0].unionByName(frames[1]).unionByName(frames[2])
    return unioned.groupBy("entity", "rule").agg(
        F.count("*").alias("rows_quarantined"),
        F.max("_quarantined_at").alias("last_seen"),
    )
