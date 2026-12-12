# Setup guide

## 1. Secrets: one workspace per GitHub Environment

Repo → **Settings → Environments** → create `dev`, `test`, `sit`, `prod`. On each one, add:

| Secret | Value |
|---|---|
| `DATABRICKS_HOST` | that environment's workspace URL |
| `DATABRICKS_TOKEN` | a token (ideally a service principal's) for that workspace. Optional here: falls back to the repository secret |

Add `DATABRICKS_TOKEN` once at **Settings → Secrets and variables → Actions** as a repository-level fallback.

On `prod`, tick **Required reviewers** and add yourself.

> Enterprise: use one **service principal per environment** with GitHub OIDC federation instead of tokens, and set `run_as` in the `prod` target.

## 2. First deploy

Push to `main`, or **Actions → cd → Run workflow**:

```
tests → dev (deploy + smoke) → test (deploy + smoke) → sit (deploy) → ⏸ prod (approve, deploy)
```

Each deploy creates that environment's three catalogs, schemas and landing volume if they're missing.

## 3. Watch it react to files

```bash
databricks bundle run simulate_source_files -t dev                         # normal batch
databricks bundle run simulate_source_files -t dev --params scenario=late_claims
```

Within about a minute, **Jobs & Pipelines → uk_insure_ingest_on_file_arrival** starts on its own, and the pipeline graph fills raw → refined → consumption.

Scenarios: `normal`, `policy_changes` (SCD2 versions), `late_claims`, `bad_records` (lands in quarantine).

## 4. Explore the data

```sql
SELECT * FROM uk_insure_consumption_dev.marts.loss_ratio_by_product;
SELECT * FROM uk_insure_consumption_dev.marts.data_quality_summary;

-- policy history
SELECT policy_id, version, status, annual_premium, __START_AT, __END_AT
FROM uk_insure_refined_dev.silver.policies
ORDER BY policy_id, __START_AT;
```

## Free Edition notes

- One workspace, so all four Environments use the same `DATABRICKS_HOST` for now.
- One active pipeline at a time. CD deploys environments one after another, so this isn't a problem.
- Serverless compute has daily quotas. If a run fails with a quota error, it resumes the next day.
