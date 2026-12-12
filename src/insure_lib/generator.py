"""
Synthetic UK insurance source data: customers, policies and claims.

Pure Python (no Spark), so it can be unit-tested anywhere. The simulator notebook turns
these rows into Parquet files in the landing volume.

Scenarios
---------
normal          new customers, new policies on them, a few claims
policy_changes  existing policies change status / premium (exercises SCD2 in refined)
late_claims     claims whose loss date is weeks before they're reported
bad_records     rows that should fail refined-layer expectations and land in quarantine
"""

import random
import uuid
from datetime import date, datetime, timedelta, timezone

PRODUCTS = {
    "MOTOR":  (350, 1800),
    "HOME":   (180, 900),
    "TRAVEL": (40, 250),
    "PET":    (120, 700),
}
CLAIM_TYPES = {
    "MOTOR":  ["ACCIDENT", "THEFT", "WINDSCREEN"],
    "HOME":   ["ESCAPE_OF_WATER", "STORM", "BURGLARY", "FIRE"],
    "TRAVEL": ["MEDICAL", "CANCELLATION", "BAGGAGE"],
    "PET":    ["ILLNESS", "INJURY"],
}
REGIONS = {
    "London":        ["E1", "N1", "SW1", "W1", "HA7"],
    "South East":    ["RG1", "GU1", "BN1"],
    "Midlands":      ["LE1", "B1", "NG1"],
    "North West":    ["M1", "L1"],
    "Scotland":      ["EH1", "G1"],
}
FIRST = ["Olivia", "Amelia", "Isla", "Ava", "Noah", "Oliver", "George", "Arthur", "Priya", "Arjun"]
LAST  = ["Smith", "Jones", "Taylor", "Brown", "Williams", "Patel", "Khan", "Evans", "Wilson", "Murphy"]
SCENARIOS = ("normal", "policy_changes", "late_claims", "bad_records")


def _now() -> datetime:
    return datetime.now(timezone.utc).replace(microsecond=0, tzinfo=None)


def customers(n: int, rng: random.Random) -> list[dict]:
    rows = []
    for _ in range(n):
        region = rng.choice(list(REGIONS))
        rows.append({
            "customer_id":   f"C-{uuid.UUID(int=rng.getrandbits(128)).hex[:10].upper()}",
            "first_name":    rng.choice(FIRST),
            "last_name":     rng.choice(LAST),
            "date_of_birth": date(1950, 1, 1) + timedelta(days=rng.randint(0, 365 * 55)),
            "email":         None,   # filled below so it's derived from the name
            "postcode_area": rng.choice(REGIONS[region]),
            "region":        region,
            "updated_at":    _now(),
        })
        rows[-1]["email"] = f"{rows[-1]['first_name']}.{rows[-1]['last_name']}{rng.randint(1, 999)}@example.co.uk".lower()
    return rows


def policies(customer_rows: list[dict], rng: random.Random, per_customer: tuple = (1, 2)) -> list[dict]:
    rows = []
    for c in customer_rows:
        for _ in range(rng.randint(*per_customer)):
            product = rng.choice(list(PRODUCTS))
            lo, hi = PRODUCTS[product]
            start = date.today() - timedelta(days=rng.randint(0, 330))
            rows.append({
                "policy_id":      f"P-{uuid.UUID(int=rng.getrandbits(128)).hex[:10].upper()}",
                "customer_id":    c["customer_id"],
                "product":        product,
                "start_date":     start,
                "end_date":       start + timedelta(days=365),
                "annual_premium": round(rng.uniform(lo, hi), 2),
                "status":         "ACTIVE",
                "version":        1,
                "updated_at":     _now(),
            })
    return rows


def claims(policy_rows: list[dict], rng: random.Random, rate: float = 0.15, late: bool = False) -> list[dict]:
    rows = []
    for p in policy_rows:
        if rng.random() > rate:
            continue
        lag = rng.randint(30, 90) if late else rng.randint(0, 10)
        # Loss sometime during cover, but early enough that it has already been reported by today
        latest_loss = date.today() - timedelta(days=lag)
        loss = min(p["start_date"] + timedelta(days=rng.randint(1, 200)), latest_loss)
        reserve = round(rng.uniform(150, 12000), 2)
        rows.append({
            "claim_id":       f"CL-{uuid.UUID(int=rng.getrandbits(128)).hex[:10].upper()}",
            "policy_id":      p["policy_id"],
            "claim_type":     rng.choice(CLAIM_TYPES[p["product"]]),
            "loss_date":      loss,
            "reported_date":  loss + timedelta(days=lag),
            "reserve_amount": reserve,
            "paid_amount":    round(reserve * rng.choice([0, 0, 0.4, 1.0]), 2),
            "status":         rng.choice(["OPEN", "OPEN", "SETTLED", "DECLINED"]),
            "updated_at":     _now(),
        })
    return rows


def policy_changes(policy_rows: list[dict], rng: random.Random, share: float = 0.3) -> list[dict]:
    """New versions of existing policies: mid-term adjustment, cancellation or renewal uplift."""
    changed = []
    for p in policy_rows:
        if rng.random() > share:
            continue
        new = dict(p)
        action = rng.choice(["MTA", "CANCEL", "UPLIFT"])
        if action == "CANCEL":
            new["status"] = "CANCELLED"
        else:
            new["annual_premium"] = round(p["annual_premium"] * rng.uniform(1.03, 1.15), 2)
        new["version"] = p["version"] + 1
        new["updated_at"] = _now() + timedelta(seconds=1)
        changed.append(new)
    return changed


def bad_records(rng: random.Random) -> dict[str, list[dict]]:
    """Rows the refined layer must reject (they go to quarantine, never to marts)."""
    good_c = customers(1, rng)[0]
    good_p = policies([good_c], rng, per_customer=(1, 1))[0]
    return {
        "customers": [{**good_c, "customer_id": None}],                               # missing key
        "policies":  [{**good_p, "annual_premium": -50.0},                             # negative premium
                      {**good_p, "policy_id": "P-BADDATES01",
                       "end_date": good_p["start_date"] - timedelta(days=1)}],         # ends before it starts
        "claims":    [{"claim_id": "CL-BAD0000001", "policy_id": good_p["policy_id"],
                       "claim_type": "ACCIDENT", "loss_date": date.today() + timedelta(days=30),
                       "reported_date": date.today(), "reserve_amount": 500.0, "paid_amount": 900.0,
                       "status": "OPEN", "updated_at": _now()}],                       # future loss, paid > reserve
    }


def build_batch(scenario: str, batch_size: int, seed: int | None = None) -> dict[str, list[dict]]:
    """Everything one simulator run drops, keyed by entity folder."""
    if scenario not in SCENARIOS:
        raise ValueError(f"Unknown scenario {scenario!r}; pick one of {SCENARIOS}")
    rng = random.Random(seed)
    cust = customers(max(1, batch_size // 2), rng)
    pols = policies(cust, rng)
    batch = {"customers": cust, "policies": pols, "claims": claims(pols, rng, late=(scenario == "late_claims"))}

    if scenario == "policy_changes":
        batch["policies"] = pols + policy_changes(pols, rng)
    if scenario == "bad_records":
        for entity, rows in bad_records(rng).items():
            batch[entity] = batch[entity] + rows
    return batch
