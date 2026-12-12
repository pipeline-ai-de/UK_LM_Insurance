# Databricks notebook source

# COMMAND ----------

# Post-deploy smoke checks: fail the job (and the CI stage) if any layer is empty
# or the refined layer let bad data through.

raw         = dbutils.widgets.get("raw_catalog")
refined     = dbutils.widgets.get("refined_catalog")
consumption = dbutils.widgets.get("consumption_catalog")

must_have_rows = [
    f"{raw}.bronze.customers", f"{raw}.bronze.policies", f"{raw}.bronze.claims",
    f"{refined}.silver.customers", f"{refined}.silver.policies", f"{refined}.silver.claims",
    f"{consumption}.marts.policy_book", f"{consumption}.marts.claims_monthly",
    f"{consumption}.marts.loss_ratio_by_product", f"{consumption}.marts.customer_360",
]

problems = []
for t in must_have_rows:
    n = spark.table(t).count()
    print(f"{n:>8}  {t}")
    if n == 0:
        problems.append(f"{t} is empty")

# COMMAND ----------

# Refined must never contain rows that break the rules
leaks = {
    f"{refined}.silver.policies": "annual_premium <= 0 OR end_date <= start_date",
    f"{refined}.silver.claims":   "loss_date > current_date() OR paid_amount > reserve_amount",
    f"{refined}.silver.customers": "customer_id IS NULL",
}
for table, bad in leaks.items():
    n = spark.table(table).filter(bad).count()
    if n:
        problems.append(f"{n} invalid rows leaked into {table}")

# SCD2 sanity: at most one open version per key
dupes = spark.sql(f"""
    SELECT policy_id FROM {refined}.silver.policies WHERE __END_AT IS NULL
    GROUP BY policy_id HAVING count(*) > 1
""").count()
if dupes:
    problems.append(f"{dupes} policies have more than one current version")

if problems:
    raise AssertionError("Smoke checks failed:\n  - " + "\n  - ".join(problems))

print("\nAll smoke checks passed ✅")
