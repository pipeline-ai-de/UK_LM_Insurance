import os
import sys
from datetime import date

import pandas as pd
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from insure_lib.generator import SCENARIOS, build_batch  # noqa: E402


@pytest.mark.parametrize("scenario", SCENARIOS)
def test_every_scenario_produces_all_entities(scenario):
    batch = build_batch(scenario, 100, seed=1)
    assert set(batch) == {"customers", "policies", "claims"}
    assert batch["customers"] and batch["policies"]


def test_unknown_scenario_rejected():
    with pytest.raises(ValueError):
        build_batch("nonsense", 10)


def test_policies_reference_real_customers():
    batch = build_batch("normal", 200, seed=2)
    ids = {c["customer_id"] for c in batch["customers"]}
    assert all(p["customer_id"] in ids for p in batch["policies"])


def test_claims_reference_real_policies_and_are_sane():
    batch = build_batch("normal", 400, seed=3)
    pol = {p["policy_id"] for p in batch["policies"]}
    for c in batch["claims"]:
        assert c["policy_id"] in pol
        assert c["reported_date"] >= c["loss_date"]
        assert c["paid_amount"] <= c["reserve_amount"]


def test_policy_changes_add_new_versions_of_existing_policies():
    batch = build_batch("policy_changes", 300, seed=4)
    versions = {}
    for p in batch["policies"]:
        versions.setdefault(p["policy_id"], []).append(p["version"])
    assert any(sorted(v) == [1, 2] for v in versions.values())


def test_late_claims_are_late():
    batch = build_batch("late_claims", 400, seed=5)
    lags = [(c["reported_date"] - c["loss_date"]).days for c in batch["claims"]]
    assert lags and min(lags) >= 30


def test_bad_records_scenario_includes_rule_breakers():
    batch = build_batch("bad_records", 50, seed=6)
    assert any(c["customer_id"] is None for c in batch["customers"])
    assert any(p["annual_premium"] < 0 for p in batch["policies"])
    assert any(p["end_date"] <= p["start_date"] for p in batch["policies"])
    assert any(c["loss_date"] > date.today() for c in batch["claims"])


def test_batch_round_trips_through_parquet(tmp_path):
    batch = build_batch("normal", 50, seed=7)
    for entity, rows in batch.items():
        if not rows:
            continue
        path = tmp_path / f"{entity}.parquet"
        pd.DataFrame(rows).to_parquet(path, engine="pyarrow", index=False)
        assert len(pd.read_parquet(path)) == len(rows)
