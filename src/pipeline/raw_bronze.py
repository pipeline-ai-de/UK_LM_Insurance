# RAW layer → uk_insure_raw_<env>.bronze
#
# Auto Loader picks up every new Parquet file in the landing volume, exactly once.
# Bronze keeps the data as landed, plus lineage, so anything downstream can be replayed.

from pyspark import pipelines as dp
from pyspark.sql import functions as F

raw_catalog  = spark.conf.get("raw_catalog")
landing_path = spark.conf.get("landing_path")


def landed(entity: str):
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("pathGlobFilter", "*.parquet")
        .load(f"{landing_path}/{entity}")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_file_modified_at", F.col("_metadata.file_modification_time"))
        .withColumn("_ingested_at", F.current_timestamp())
    )


@dp.table(name=f"{raw_catalog}.bronze.customers", comment="Customers as landed from the policy admin system.")
def bronze_customers():
    return landed("customers")


@dp.table(name=f"{raw_catalog}.bronze.policies", comment="Policy versions as landed (one row per change).")
def bronze_policies():
    return landed("policies")


@dp.table(name=f"{raw_catalog}.bronze.claims", comment="Claim snapshots as landed from the claims system.")
def bronze_claims():
    return landed("claims")
