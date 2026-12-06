# Architecture

## Overview

```mermaid
flowchart LR
  subgraph Sources
    TLC[NYC TLC Parquet files]
    OM[Open-Meteo API]
    GH[GitHub REST API]
  end
  subgraph Ingest
    FX[File extractor]
    AX[API extractor\nretry · rate limit · pagination]
    ST[(ops.ingest_state\nwatermarks · checkpoints)]
  end
  subgraph Lakehouse[Apache Iceberg]
    B[bronze.*\nas landed + metadata]
    S[silver.*\ntyped · deduped · MERGE]
    R[silver._rejects]
    G[gold.*\ndbt marts · incremental MERGE]
  end
  subgraph Serving[Optional serving]
    SF[(Snowflake\nGOLD schema)]
  end
  AF{{Airflow\nlakehouse_daily DAG}}
  subgraph Controls
    Q[quality checks\nreconciliation]
    F[freshness SLAs]
    L[(ops.run_log)]
    C[classification registry]
  end
  TLC --> FX --> B
  OM --> AX --> B
  GH --> AX
  AX <--> ST
  FX <--> ST
  B -->|bronze_to_silver\nconfig-driven| S
  B --> R
  S -->|dbt build\nstaging → marts| G
  S -. export-silver + COPY INTO .-> SF
  SF -. dbt --target snowflake .-> SF
  AF -. schedules .-> FX & AX
  AF -. schedules .-> B
  AF -. schedules .-> G
  S & G --> Q --> L
  S & G --> F --> L
  C -. CI gate .-> S & G
```

**Local mode** (default): PySpark with an Iceberg Hadoop catalog in `./warehouse`; Silver built by PySpark jobs, Gold built by dbt (`dbt-spark`, session method, same Spark session config); Airflow orchestrates (`airflow dags test` for the demo, `airflow standalone` for the UI).
**AWS mode** (described in Terraform, never deployed): Silver jobs run as AWS Glue jobs, the catalog is the Glue Data Catalog over S3 Tables, Amazon MWAA runs the same DAG files, Lake Formation governs access, CloudWatch and SNS alert.
**Snowflake mode** (optional, manual): Silver exported to Parquet and loaded with `COPY INTO`; the same dbt marts build on Snowflake with `--target snowflake`; Snowflake objects, roles and masking policies defined in Terraform.

## Layers

| Layer | Purpose | Write pattern | Retention |
|---|---|---|---|
| `bronze` | Source data as landed, plus `_source`, `_batch_id`, `_ingested_at`, `_source_file`/`_request_url` | Append | 90 days of snapshots |
| `silver` | Typed, validated, deduplicated, one row per business key | `MERGE INTO` on keys | 30 days of snapshots |
| `silver._rejects` | Rows that failed a rule, with the rule name | Append | 30 days |
| `gold` | Business models for analytics (dbt marts) | dbt incremental `merge` on the model's grain, lookback window | 30 days of snapshots |
| `ops` | `ingest_state`, `run_log` | Upsert / append | Indefinite |

## Data model

**Silver**
- `silver.taxi_trips`: key `trip_id` (hash of vendor, pickup time, dropoff time, PU/DO zone, fare); partitioned by `months(pickup_at)`.
- `silver.taxi_zones`: key `zone_id`.
- `silver.weather_daily`: key `(date, location)`.
- `silver.gh_issues`: key `(repo, number)`; `is_pull_request`, `state`, `created_at`, `closed_at`, `merged_at`, `author_login` (classified `personal`), `updated_at`.

**Gold**
- `gold.daily_trip_demand`: `(date, borough)` → trips, revenue, avg_fare, avg_distance_mi, precip_mm, temp_max_c.
- `gold.zone_hourly_demand`: `(zone_id, hour_of_week)` → trips, median_fare.
- `gold.oss_project_health`: `(repo, iso_week)` → issues_opened, issues_closed, prs_merged, median_hours_to_close, contributors (count only, no logins).

## Key components

- **`ingest/http_client.py`**: one client for all APIs. Exponential backoff with jitter, `Retry-After` and `X-RateLimit-Reset` aware, request budget per run, structured logging of every retry.
- **`ingest/github.py`**: follows `Link: rel="next"`, loads with `since=<watermark>`, writes a checkpoint (`last_page_url`, `max_updated_at`) after every page, so a crash resumes where it stopped.
- **`jobs/bronze_to_silver.py`**: reads a table YAML (keys, column map, casts, checks), dedupes by key on latest `_ingested_at`, splits valid and rejected rows, `MERGE INTO` Silver, then reconciles counts.
- **`spark/iceberg.py`**: helpers for MERGE, schema evolution (add nullable columns, fail on type change), and maintenance (`rewrite_data_files`, `expire_snapshots`, `remove_orphan_files`).
- **`quality/`**: declarative checks evaluated in Spark; results go to `ops.run_log` and fail the run when severity is `error`.
- **`governance/`**: loads classifications from table YAMLs; a CI script fails on unclassified columns or `personal` columns in Gold.
- **`dbt/`**: `sources.yml` declares Silver tables with `loaded_at_field` and freshness; `models/staging/stg_*.sql` (views: rename, light casting); `models/marts/*.sql` (Gold, incremental merge); `schema.yml` with descriptions, tests and `meta.classification`; `macros/` for cross-database helpers (`median`, ISO week) so marts compile on Spark and Snowflake; `profiles.yml` reads everything from env vars.
- **`dags/lakehouse_daily.py`**: dynamic task mapping over `sources/*.yaml` and `tables/*.yaml`, so adding a source YAML adds a task with no DAG edit; `dbt build --select marts` as one task (tests included); checks last. `dags/iceberg_maintenance.py` runs weekly.

## Infrastructure (Terraform, validate-only)

```
infra/terraform/
  versions.tf               terraform + provider pins
  modules/
    storage/                S3 Tables bucket, namespaces (bronze/silver/gold/ops), artifact bucket + lifecycle
    catalog/                Glue Data Catalog database registrations
    glue_job/               one Glue job (script location, worker type, retries, job bookmarks off, logging)
    iam/                    job role, analyst read-only role, least-privilege policies on named ARNs
    governance/             Lake Formation tags (classification, layer) and tag-based grants
    orchestration/          Amazon MWAA environment, DAG + requirements bucket, execution role, private networking
    maintenance/            scheduled compaction and snapshot-expiry jobs
    monitoring/             CloudWatch alarms (job failure, freshness metric), SNS topic
    github_oidc/            OIDC provider + deploy role trusted only for this repo's main branch
  envs/
    dev/  prod/             compose modules; different schedules, worker sizes, alarm thresholds
  snowflake/                separate root module (Snowflake-Labs/snowflake provider): database, schemas,
                            X-Small warehouse (auto_suspend 60) + resource monitor, TRANSFORMER/ANALYST
                            roles and grants, masking policy on personal columns
```

## Design decisions (ADRs in `docs/adr/`)

1. **ADR-001 Iceberg over plain Parquet or Delta:** ACID MERGE, schema evolution, hidden partitioning, native AWS support via S3 Tables and Glue.
2. **ADR-002 Config-driven Silver:** one tested job beats N bespoke jobs; new tables are YAML reviews, not code reviews.
3. **ADR-003 MERGE on business keys for idempotency:** safe re-runs and backfills; append-only Bronze keeps the audit trail.
4. **ADR-004 Merge-on-read for frequently updated tables (`silver.gh_issues`), copy-on-write for append-heavy tables (`silver.taxi_trips`):** trades read cost for cheap updates; maintenance compacts deletes.
5. **ADR-005 Validate-only Terraform:** proves IaC design without cost or credentials; OIDC deploy workflow is present but disabled.
6. **ADR-006 Rejects table instead of dropping rows:** makes data loss visible and reconcilable.
7. **ADR-007 PySpark for Silver, dbt for Gold:** Silver is generic, config-driven plumbing (schema evolution, rejects, reconciliation) that is easier in Python; Gold is business logic that analysts should be able to read, test and document in SQL, with lineage for free.
8. **ADR-008 Airflow over a hand-rolled runner or Step Functions:** industry-standard scheduling, retries, backfills and UI; runs identically on a laptop and on MWAA. DAGs stay thin so the CLI remains the unit of work.
9. **ADR-009 Snowflake as an optional serving target, not the lakehouse:** Iceberg stays the system of record; Snowflake proves the Gold layer is warehouse-portable and gives a familiar SQL endpoint, without making CI depend on a paid account.

## Failure modes and how the design handles them

| Failure | Handling |
|---|---|
| API rate limit or 5xx | Backoff, honour reset headers, resume from checkpoint on next run |
| Crash mid-backfill | Checkpoint per page or file; re-run continues |
| Duplicate delivery | Dedup on keys + MERGE; reconciliation proves counts |
| Source adds a column | Added to Silver automatically as nullable |
| Source changes a column type | Run fails with a clear error; runbook explains the fix |
| Small files / many delete files | Scheduled compaction and snapshot expiry (runbook: `docs/runbooks/iceberg-maintenance.md`) |
| Stale data | Freshness SLA alert; `dbt source freshness` fails the DAG |
| Upstream task fails | Airflow retries with exponential backoff, then `on_failure_callback` alerts; downstream tasks are skipped, not run on partial data |
| Late-arriving data | dbt incremental lookback window re-merges the last N days |
| Gold model drift between Spark and Snowflake | `dbt parse --target snowflake` in CI; cross-database macros only |
