# Architecture

## Data flow

```
 Policy admin / claims systems                         (simulated by uk_insure_simulate_source_files)
        │  Parquet
        ▼
 /Volumes/uk_insure_raw_<env>/landing/files/{customers,policies,claims}/
        │  new file  ──►  file arrival trigger (60s cooldown, 60s debounce)
        ▼
 ┌───────────────── Lakeflow pipeline: uk_insure_medallion_<env> (serverless, triggered) ─────────────────┐
 │                                                                                                         │
 │  RAW          uk_insure_raw_<env>.bronze        customers · policies · claims                           │
 │               Auto Loader, exactly-once, schema evolution, file lineage                                 │
 │                     │                                                                                   │
 │  REFINED      uk_insure_refined_<env>.silver    customers (SCD2) · policies (SCD2) · claims (SCD1)       │
 │               expectations drop bad rows ──► quarantine_customers / _policies / _claims              │
 │                     │                                                                                   │
 │  CONSUMPTION  uk_insure_consumption_<env>.marts policy_book · claims_monthly · loss_ratio_by_product   │
 │                                                 customer_360 · data_quality_summary                     │
 └─────────────────────────────────────────────────────────────────────────────────────────────────────────┘
```

## One workspace per environment

| | dev | test | sit | prod |
|---|---|---|---|---|
| Workspace | own workspace | own workspace | own workspace | own workspace |
| Cloud account | AWS dev | AWS test | AWS sit | AWS prod |
| `DATABRICKS_HOST` | GitHub Environment `dev` | `test` | `sit` | `prod` |
| Catalogs | `uk_insure_*_dev` | `uk_insure_*_test` | `uk_insure_*_sit` | `uk_insure_*_prod` |
| Sample data | yes (smoke test) | yes (smoke test) | no | no |
| Deploy gate | — | — | — | required reviewer |

**Why suffix catalogs when the workspaces are already separate?** Unity Catalog has one metastore per region, and every workspace in that region attaches to it. Catalog names must be unique across the metastore, so `uk_insure_raw` can only exist once. The suffix makes names unique, and **workspace–catalog binding** makes each catalog visible only in its own workspace:

```sql
-- once per catalog, by a metastore admin
ALTER CATALOG uk_insure_raw_prod SET ISOLATION MODE ISOLATED;
-- then bind it to the prod workspace only (Catalog Explorer → Workspaces, or
-- PATCH /api/2.1/unity-catalog/bindings/catalog/uk_insure_raw_prod)
```

On Databricks Free Edition there's a single workspace, so all four GitHub Environments point at the same host for now. Moving to real workspaces only means changing each Environment's `DATABRICKS_HOST` (and token). The code doesn't change.

## Layer contracts

| Layer | Catalog | Who writes | Who reads | Guarantees |
|---|---|---|---|---|
| Raw | `uk_insure_raw_<env>` | source systems (files), pipeline (bronze) | data engineers | everything that arrived, unchanged, with file lineage; replayable |
| Refined | `uk_insure_refined_<env>` | pipeline only | engineers, analysts | typed, validated, deduplicated, history kept (SCD2), rejects quarantined |
| Consumption | `uk_insure_consumption_<env>` | pipeline only | BI, actuaries, business | business definitions (loss ratio, in-force book), always consistent with refined |

## Real-time design choices

- **File arrival trigger, not continuous streaming.** Files trigger a run within about a minute, and nothing runs while idle. Continuous mode would cut latency to seconds but keep compute running 24/7.
- **Cooldown + debounce.** A source dropping 300 files in a burst causes one pipeline run, not 300.
- **Queueing on the ingest job.** Arrivals during a running update are queued, never lost.
- **Auto Loader inside the pipeline.** Exactly-once file tracking means re-runs and retries never duplicate data.
- **Late data.** Claims reported weeks after the loss land in the right `loss_month`. Materialized views in consumption recompute the affected months automatically.
