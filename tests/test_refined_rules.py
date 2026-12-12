"""
The refined-layer expectations, evaluated on a local SparkSession against generated data:
good rows must pass every rule, and each deliberately bad row must break at least one.
"""

import ast
import os
import sys

import pytest
from pyspark.sql import SparkSession, functions as F

ROOT = os.path.join(os.path.dirname(__file__), "..")
sys.path.insert(0, os.path.join(ROOT, "src"))
from insure_lib.generator import bad_records, build_batch  # noqa: E402


def _load_rules():
    """Read the `rules` dict straight out of the pipeline source, so tests and pipeline can't drift."""
    tree = ast.parse(open(os.path.join(ROOT, "src", "pipeline", "refined_silver.py")).read())
    for node in tree.body:
        if isinstance(node, ast.Assign) and getattr(node.targets[0], "id", None) == "rules":
            return ast.literal_eval(node.value)
    raise AssertionError("rules dict not found in refined_silver.py")


RULES = _load_rules()

SCHEMAS = {
    "customers": "customer_id string, first_name string, last_name string, date_of_birth date, "
                 "email string, postcode_area string, region string, updated_at timestamp",
    "policies":  "policy_id string, customer_id string, product string, start_date date, end_date date, "
                 "annual_premium double, status string, version int, updated_at timestamp",
    "claims":    "claim_id string, policy_id string, claim_type string, loss_date date, reported_date date, "
                 "reserve_amount double, paid_amount double, status string, updated_at timestamp",
}


@pytest.fixture(scope="session")
def spark():
    s = (SparkSession.builder.master("local[1]").appName("rules")
         .config("spark.sql.shuffle.partitions", "1").config("spark.ui.enabled", "false")
         .getOrCreate())
    yield s
    s.stop()


def _failing(spark, entity, rows):
    df = spark.createDataFrame(rows, SCHEMAS[entity])
    cond = " OR ".join(f"NOT coalesce({e}, false)" for e in RULES[entity].values())
    return df.filter(cond).count()


@pytest.mark.parametrize("entity", ["customers", "policies", "claims"])
def test_good_rows_pass_every_rule(spark, entity):
    rows = build_batch("normal", 200, seed=11)[entity]
    if rows:
        assert _failing(spark, entity, rows) == 0


@pytest.mark.parametrize("entity", ["customers", "policies", "claims"])
def test_bad_rows_are_caught(spark, entity):
    import random
    rows = bad_records(random.Random(12))[entity]
    assert _failing(spark, entity, rows) == len(rows)
