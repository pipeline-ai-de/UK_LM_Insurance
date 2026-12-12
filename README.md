# UK LM Insurance — Lakehouse

An event-driven insurance data platform on Databricks. Parquet files from policy-admin and claims systems land in a raw layer and **automatically** flow through refined and consumption layers. It's deployed with Asset Bundles to **four environments, each in its own workspace**, with environment-suffixed catalogs.

```
 Parquet lands ──► file arrival trigger ──► Lakeflow pipeline
                                              │
   uk_insure_raw_<env>          bronze  ◄─────┤  Auto Loader, exactly-once, lineage
   uk_insure_refined_<env>      silver  ◄─────┤  expectations, quarantine, SCD2 history
   uk_insure_consumption_<env>  marts   ◄─────┘  loss ratio, in-force book, claims, customer 360
```

| | dev | test | sit | prod |
|---|---|---|---|---|
| Workspace | own | own | own | own |
| Catalogs | `uk_insure_{raw,refined,consumption}_dev` | `…_test` | `…_sit` | `…_prod` |
| Deploy | auto + smoke test | auto + smoke test | auto | approval |

## What's inside

- **Real-time ingestion without always-on compute:** a file arrival trigger on a UC volume, with cooldown, debounce and queueing.
- **One pipeline, three catalogs:** a Lakeflow Declarative Pipeline publishing bronze, silver and marts to separate catalogs.
- **Refined layer:** declarative data-quality rules with a quarantine table per entity (and the reason each row failed); SCD2 for customers and policies, SCD1 for claims, via AUTO CDC.
- **Consumption layer:** policy book, monthly claims, loss ratio by product, customer 360 and a data-quality summary, all as materialized views, so late claims correct past months automatically.
- **Workspace-per-environment CI/CD:** each GitHub Environment carries its own `DATABRICKS_HOST`. The bundle never hard-codes a workspace.
- **Tests:** the generator and the refined-layer rules are unit-tested. The rules are read straight out of the pipeline file, so tests and pipeline can't drift apart.
- **Post-deploy smoke checks:** every layer is non-empty, no bad rows reach refined, and each policy has exactly one current SCD2 version.

## Layout

```
├── databricks.yml                     4 targets (dev/test/sit/prod), catalogs per env
├── resources/
│   ├── setup_job.yml                  catalogs, schemas, landing volume (idempotent)
│   ├── pipeline.yml                   Lakeflow pipeline → 3 catalogs
│   ├── ingest_job.yml                 file arrival trigger → pipeline
│   ├── simulator_job.yml              drops sample Parquet (4 scenarios)
│   └── smoke_checks_job.yml           post-deploy assertions
├── src/
│   ├── setup/create_catalogs.py
│   ├── pipeline/raw_bronze.py · refined_silver.py · consumption_marts.py
│   ├── simulator/drop_sample_files.py
│   ├── checks/smoke_checks.py
│   └── insure_lib/generator.py        synthetic customers, policies, claims
├── tests/                             pytest (generator + refined rules on local Spark)
├── .github/workflows/                 ci · cd · manual · _deploy (reusable)
└── docs/architecture.md · setup-guide.md
```

## Quick start

See [docs/setup-guide.md](docs/setup-guide.md). In short: create four GitHub Environments with a `DATABRICKS_HOST` each, add a `DATABRICKS_TOKEN`, and push to `main`. Then drop files:

```bash
databricks bundle run simulate_source_files -t dev --params scenario=late_claims
```

…and watch the ingest job start by itself.

All data is synthetic.
