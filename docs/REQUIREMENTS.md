# Requirements

## Purpose
Demonstrate production data-engineering practice end to end, in a repository a hiring manager can read in 10 minutes and run in 5:

- Lakehouse design on Apache Iceberg with Bronze, Silver and Gold layers.
- Batch file ingestion and paginated, rate-limited API ingestion with incremental watermarks and resumable backfills.
- Config-driven, idempotent PySpark transformations into Silver; tested, documented dbt models for Gold.
- Airflow orchestration with retries, SLAs and backfills.
- A warehouse-portable Gold layer that also builds on Snowflake.
- Data quality, reconciliation, freshness monitoring and governance treated as first-class features.
- Infrastructure as code and CI/CD that look like a real AWS deployment, without deploying anything.

## Data sources (all public)

| Source | Type | What it exercises |
|---|---|---|
| NYC TLC yellow taxi trips + taxi zone lookup | Monthly Parquet files and a CSV | Large-ish batch files, schema drift between months, partitioning |
| Open-Meteo historical weather API (no key) | JSON over HTTP, date-range requests | API ingestion, retries, daily incremental loads |
| GitHub REST API: issues and pull requests for a configurable list of open-source data projects (default: apache/iceberg, apache/spark, duckdb/duckdb) | Paginated JSON (Link headers), rate-limited | Cursor pagination, rate-limit handling, `since` watermarks, resumable backfill, upserts of changing records |

Fixtures: a trimmed sample of each source is checked into `tests/fixtures/` so tests and `make demo` run offline.

## Functional requirements

**FR-1 Ingestion (Bronze)**
- FR-1.1 Land each source as-is into `bronze.<source>_<entity>` with ingestion metadata columns.
- FR-1.2 File sources are discovered by month; already-ingested files are skipped (tracked in `ops.ingest_state`).
- FR-1.3 API sources load incrementally from a stored high watermark (`updated_at` for GitHub, date for Open-Meteo).
- FR-1.4 API client: exponential backoff with jitter on 429/5xx, honours `Retry-After` and GitHub's `X-RateLimit-Reset`, max retries configurable.
- FR-1.5 Backfills are resumable: a checkpoint is written after every page or file, and a re-run continues from the last checkpoint.
- FR-1.6 Adding a new source of an existing type requires only a new YAML file in `src/lakehouse/sources/`.

**FR-2 Transformation (Silver)**
- FR-2.1 One generic `bronze_to_silver` job driven by `tables/*.yaml`: type casting, column renames, null handling, deduplication on business keys (latest `_ingested_at` wins).
- FR-2.2 Writes are `MERGE INTO` on business keys; re-running the same batch is a no-op.
- FR-2.3 Rows failing a rule go to `silver._rejects` with `table`, `rule`, `record`, `batch_id`.
- FR-2.4 Schema evolution: new nullable columns in the source are added automatically; type changes fail the run with a clear error.

**FR-3 Modelling (Gold, in dbt)**
- FR-3.0 Gold is a dbt project (`dbt/`): `staging` models are views over Silver Iceberg tables declared as dbt `sources` (with `freshness` blocks); `marts` models are the Gold tables, materialized `incremental` with `incremental_strategy: merge` and `file_format: iceberg` on the local target.
- FR-3.1 `gold.daily_trip_demand`: date × borough: trips, revenue, average fare and distance, joined to daily weather (precipitation, max temperature).
- FR-3.2 `gold.zone_hourly_demand`: pickup zone × hour of week: trips and median fare.
- FR-3.3 `gold.oss_project_health`: repository × ISO week: issues opened and closed, PRs merged, median hours to close, distinct contributors.
- FR-3.4 Gold tables are rebuilt incrementally for affected partitions only (dbt `is_incremental()` filter on the partition column with a configurable lookback).
- FR-3.5 Every Gold model has generic tests (`unique`/`not_null` on its grain, `accepted_values`, `relationships`) and at least one singular test (e.g. revenue is never negative; closed issues ≤ opened + backlog).
- FR-3.6 `dbt docs generate` output (lineage graph) is published as a CI artifact and linked from the README.

**FR-4 Data quality and reconciliation**
- FR-4.1 Declarative checks per table: not-null, unique keys, numeric ranges, accepted values, referential (zone ids exist).
- FR-4.2 Reconciliation: Bronze row count = Silver rows + rejects + duplicates removed, per batch; a mismatch fails the run.
- FR-4.3 Freshness SLA per table (e.g. GitHub ≤ 26 h, weather ≤ 48 h); breaches raise an alert.
- FR-4.4 Every run writes a row to `ops.run_log` (job, batch, rows in/out/rejected, duration, status).

**FR-5 Governance**
- FR-5.1 Every Silver and Gold column has a classification: `public`, `internal`, `confidential` or `personal`.
- FR-5.2 A CI check fails if any column is unclassified or a `personal` column reaches Gold without an approved exception.
- FR-5.3 Terraform defines matching Lake Formation tags and tag-based grants (read-only `analyst` role cannot read `personal`).

**FR-6 Orchestration (Airflow)**
- FR-6.1 DAG `lakehouse_daily`: ingest (one task per source, parallel) → `bronze_to_silver` (one task per Silver table) → `dbt build --select marts` → freshness and reconciliation checks. Uses TaskFlow API or BashOperator calling the `lakehouse` CLI; no business logic in DAG files.
- FR-6.2 Every task sets `retries`, `retry_exponential_backoff` and `execution_timeout`; the DAG sets `max_active_runs=1`, `catchup=True` from a fixed `start_date` so `airflow dags backfill` replays history, and an `on_failure_callback` that posts to the alert sink.
- FR-6.3 DAG `iceberg_maintenance` (weekly): compaction, snapshot expiry, orphan-file cleanup.
- FR-6.4 `make demo` runs the whole pipeline with `airflow dags test lakehouse_daily <date>` (no scheduler or webserver needed).
- FR-6.5 In AWS mode, the same DAG files deploy to Amazon MWAA (Terraform module, validate-only).

**FR-7 Infrastructure as code (not deployed)**
- FR-7.1 Terraform modules for: S3 Tables bucket and namespaces, Glue Data Catalog, Glue jobs (one per Silver job), IAM roles (least privilege), Lake Formation tags and grants, Amazon MWAA environment and its DAG bucket, CloudWatch alarms and SNS topic, GitHub Actions OIDC role.
- FR-7.2 Two environments (`dev`, `prod`) composed from the same modules with different variables.
- FR-7.3 Passes `terraform validate`, `tflint` and `checkov` with zero high-severity findings (documented suppressions only).

**FR-9 Snowflake serving layer (optional, never required by CI)**
- FR-9.1 `infra/terraform/snowflake/`: separate root module using the `Snowflake-Labs/snowflake` provider: database `LAKEHOUSE`, schemas `SILVER`/`GOLD`, an X-Small warehouse with `auto_suspend = 60` and a resource monitor, roles `TRANSFORMER` (dbt) and `ANALYST` (read-only on `GOLD`), and a masking policy applied to every `personal` column. Validated in CI, never applied by CI.
- FR-9.2 dbt `snowflake` target: the same marts compile and build on Snowflake. CI runs `dbt parse --target snowflake` with dummy env vars to prove portability.
- FR-9.3 `lakehouse export-silver` writes Silver to Parquet; `scripts/snowflake_load.sql` stages and `COPY INTO`s it. A documented manual run on a Snowflake trial account (`make snowflake-build`) records row counts, run time and credits used in `docs/BENCHMARK.md`.

**FR-8 Developer experience**
- FR-8.1 `make demo` runs the whole pipeline offline on fixtures in under 5 minutes on a laptop.
- FR-8.2 `lakehouse` CLI: `ingest <source>`, `transform <table>`, `check`, `backfill <source> --from --to`, `status`, `export-silver`, `run-silver [--fixtures]` (ingest + all Silver tables, used by CI before dbt). Gold is built with `dbt build`.
- FR-8.3 README shows the architecture diagram, a 60-second quick start, and sample outputs (charts and tables in `docs/sample-outputs/`).

## Non-functional requirements

- **NFR-1 Idempotency:** any job can be re-run for the same batch with identical results.
- **NFR-2 Testability:** ≥ 80% line coverage on `src/`; every job has an integration test on fixtures; every dbt model has tests; DAGs pass DagBag tests.
- **NFR-3 Observability:** structured JSON logs with `run_id` and `batch_id` on every line.
- **NFR-4 Security:** no secrets in code or history; Checkov clean; IAM policies scoped to named resources.
- **NFR-5 Cost awareness:** Terraform includes Iceberg maintenance (compaction, snapshot expiry) schedules and S3 lifecycle rules; the README has a back-of-envelope monthly cost estimate.
- **NFR-6 Readability:** each module ≤ ~300 lines; ADRs explain every non-obvious choice.

## Out of scope
Real AWS deployment, Snowflake in CI (manual optional run only), streaming ingestion, BI dashboards (sample charts only), ML features.

## Definition of done (project)
- `make ci` is green locally and in GitHub Actions.
- `make demo` (via `airflow dags test`) produces all three Gold tables with all dbt tests passing, plus the sample-output report.
- README, ARCHITECTURE and at least 8 ADRs are complete; three runbooks exist.
