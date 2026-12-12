# Databricks notebook source

# COMMAND ----------

# Platform setup for one environment — safe to run any number of times.
#
#   uk_insure_raw_<env>
#     ├── landing   (schema)  → volume `files` with customers/ policies/ claims/ folders
#     └── bronze    (schema)  → raw streaming tables (created by the pipeline)
#   uk_insure_refined_<env>
#     └── silver    (schema)  → cleansed / SCD tables + quarantine
#   uk_insure_consumption_<env>
#     └── marts     (schema)  → business-facing materialized views

env                 = dbutils.widgets.get("env")
raw_catalog         = dbutils.widgets.get("raw_catalog")
refined_catalog     = dbutils.widgets.get("refined_catalog")
consumption_catalog = dbutils.widgets.get("consumption_catalog")

layout = {
    raw_catalog:         ("Raw layer — landed files and bronze tables",            ["landing", "bronze"]),
    refined_catalog:     ("Refined layer — cleansed, conformed, SCD history",       ["silver"]),
    consumption_catalog: ("Consumption layer — business marts for BI and analysts", ["marts"]),
}

for catalog, (comment, schemas) in layout.items():
    if not catalog.endswith(f"_{env}"):
        raise ValueError(f"Catalog {catalog} must end with _{env} — refusing to touch another environment")
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog} COMMENT '{comment} ({env})'")
    for s in schemas:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{s}")
    print(f"✓ {catalog}: {', '.join(schemas)}")

# COMMAND ----------

# Landing volume — the file arrival trigger watches this path

spark.sql(f"""
CREATE VOLUME IF NOT EXISTS {raw_catalog}.landing.files
COMMENT 'Parquet drops from source systems (customers, policies, claims)'
""")

landing = f"/Volumes/{raw_catalog}/landing/files"
for entity in ["customers", "policies", "claims"]:
    dbutils.fs.mkdirs(f"{landing}/{entity}")

print(f"✓ landing volume ready at {landing}")

# COMMAND ----------

# Workspace isolation (real multi-workspace estates)
# -------------------------------------------------
# On a shared regional metastore, bind each catalog to its own workspace so dev can't read prod:
#
#   ALTER CATALOG uk_insure_raw_prod SET ISOLATION MODE ISOLATED   -- or via Catalog Explorer → Workspaces
#   then add only the prod workspace ID to the catalog's bindings (REST: /api/2.1/unity-catalog/bindings)
#
# Not applied here: Free Edition runs every environment in one workspace.

display(spark.sql(f"SHOW CATALOGS LIKE 'uk_insure_*_{env}'"))
