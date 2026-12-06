# Build plan

Twelve milestones (M0–M11), each sized for one or two Claude Code sessions. Work strictly in order; each milestone ends with a green `make ci` and a merged PR. Estimated total: 4–5 weeks part-time. Fast path if time is short: M0–M5 and M9 give a runnable Iceberg + dbt + Airflow pipeline; do those first.

How to start each session with Claude Code:
> "Read CLAUDE.md and docs/. We are on milestone M<n>. Implement the unchecked tasks in order, with tests first. Stop at the end of the milestone and summarise what changed."

---

## M0. Bootstrap
- [ ] `pyproject.toml` (uv), `ruff`, `mypy --strict`, `pytest` config; `Makefile` with all targets from CLAUDE.md (stubs allowed).
- [ ] `.gitignore` (warehouse/, .jars/, .env, *.db, __pycache__), `LICENSE` (MIT), `.env.example`.
- [ ] `.github/workflows/ci.yml` per `docs/CI.md` (jobs may be placeholders that pass).
- [ ] `docs/adr/000-template.md`.
**Done when:** CI runs green on an empty package with one trivial test.

## M1. Spark and Iceberg foundation
- [ ] `make setup` downloads the Iceberg Spark runtime jar (pinned) into `.jars/`.
- [ ] `spark/session.py`: `get_spark(env)` returning a local Hadoop-catalog session; AWS Glue catalog branch present but untested.
- [ ] `spark/iceberg.py`: `ensure_namespace`, `create_table_if_not_exists`, `merge_into(df, table, keys)`.
- [ ] `config/`: pydantic models for source and table YAML; loader with validation errors that name the file and field.
- [ ] Integration test: create a table, MERGE the same batch twice, assert row count unchanged.
**Done when:** the idempotency test passes in CI (with Java 17 installed).

## M2. Batch file ingestion (NYC TLC)
- [ ] Fixtures: 2 monthly samples (~2,000 rows each, one with an extra column to simulate drift) + zone lookup CSV.
- [ ] `ingest/nyc_tlc.py`: discover months, skip ingested files via `ops.ingest_state`, append to `bronze.tlc_yellow_trips` with metadata columns.
- [ ] Unit tests for discovery and skip logic; integration test that a second run ingests nothing.
**Done when:** `lakehouse ingest nyc_tlc` lands both months once.

## M3. API ingestion (Open-Meteo, GitHub)
- [ ] `ingest/http_client.py`: retries with jitter, `Retry-After`, `X-RateLimit-Reset`, request budget; tested with `respx` (429 then 200, 503 storm, reset wait).
- [ ] `ingest/open_meteo.py`: daily incremental by date watermark.
- [ ] `ingest/github.py`: `Link` pagination, `since` watermark, checkpoint per page, resumable backfill; `GITHUB_TOKEN` optional.
- [ ] Recorded fixtures for both APIs; a test that kills a backfill after page 2 and resumes at page 3.
**Done when:** both sources load offline from fixtures and resume correctly.

## M4. Config-driven Silver
- [ ] `tables/*.yaml` for `taxi_trips`, `taxi_zones`, `weather_daily`, `gh_issues` (keys, renames, casts, checks, classification, write mode).
- [ ] `jobs/bronze_to_silver.py`: cast, rename, dedupe on keys (latest `_ingested_at`), split rejects, MERGE, schema evolution rules.
- [ ] `silver._rejects` and reconciliation (bronze = silver + rejects + dupes) per batch.
- [ ] `silver.gh_issues` created as merge-on-read; `taxi_trips` copy-on-write (ADR-004).
**Done when:** all four Silver tables build from Bronze, re-runs are no-ops, and the drift month adds a nullable column.

## M5. Gold models in dbt
- [ ] `dbt/` project scaffold: `dbt_project.yml`, `profiles.yml` with `local` (dbt-spark, `method: session`, Iceberg catalog configs matching `spark/session.py`) and `snowflake` targets, all values from env vars.
- [ ] `sources.yml`: Silver tables with `loaded_at_field` and `freshness` (warn/error).
- [ ] `models/staging/stg_taxi_trips.sql`, `stg_taxi_zones.sql`, `stg_weather_daily.sql`, `stg_gh_issues.sql` (views).
- [ ] `models/marts/daily_trip_demand.sql`, `zone_hourly_demand.sql`, `oss_project_health.sql`: `materialized='incremental'`, `incremental_strategy='merge'`, `unique_key` = grain, `file_format='iceberg'`, partition by date, `is_incremental()` lookback var (default 3 days).
- [ ] `macros/`: cross-database `median` and `iso_week` so marts compile on Spark and Snowflake.
- [ ] `schema.yml`: descriptions, `unique`/`not_null` on grain, `accepted_values`, `relationships` (zone ids), `meta.classification` on every column; two singular tests (`assert_revenue_non_negative.sql`, `assert_closed_le_opened_plus_backlog.sql`).
- [ ] Hand-computed expected outputs on fixtures, asserted by a pytest that runs `dbt build --target local` and compares with chispa.
- [ ] `make dbt-build`, `make dbt-docs` (docs into `docs/dbt/`).
- [ ] `scripts/sample_report.py`: reads Gold with DuckDB/PyIceberg, writes 3 PNG charts + markdown tables to `docs/sample-outputs/`.
**Done when:** `dbt build --target local` creates all three Gold tables with every test passing, and a second run with no new data changes nothing.

## M6. Quality and observability
- [ ] Declarative checks (not-null, unique, range, accepted values, referential) from table YAML; severities `warn`/`error`.
- [ ] `ops.run_log` written by every job; `lakehouse status` prints the last run per table.
- [ ] Freshness SLAs per table; alert sink prints to stdout or posts to `ALERT_WEBHOOK_URL` if set.
- [ ] Structured JSON logs with `run_id` and `batch_id`.
**Done when:** a deliberately bad fixture row is rejected, logged and counted, and a stale table raises an alert in a test.

## M7. Governance
- [ ] Classification on every Silver column (table YAML) and every Gold column (`meta.classification` in dbt `schema.yml`).
- [ ] `governance/check.py` + `make governance`: reads table YAML and dbt `target/manifest.json`; fails on unclassified columns or `personal` in Gold; wired into CI.
- [ ] Export classifications as JSON consumed by Terraform (`infra/terraform/generated/classifications.json`).
**Done when:** removing one classification makes CI fail with a precise message.

## M8. Terraform (validate-only)
- [ ] Modules listed in ARCHITECTURE.md; `envs/dev` and `envs/prod`.
- [ ] Lake Formation tags generated from the classification JSON; analyst role denied `personal`.
- [ ] IAM scoped to named ARNs; KMS encryption on buckets; S3 lifecycle; CloudWatch alarms + SNS.
- [ ] `make tf-check` (fmt, init -backend=false, validate, tflint, checkov) green; any Checkov suppression has an inline reason.
**Done when:** `terraform validate` and Checkov pass in CI for both envs.

## M9. Orchestration with Airflow
- [ ] `orchestration` uv dependency group: `apache-airflow` pinned with the official constraints file for Python 3.11; `AIRFLOW_HOME=./.airflow` (gitignored); `make airflow` runs `airflow standalone`.
- [ ] `dags/lakehouse_daily.py`: dynamic task mapping over source and Silver table configs → `dbt source freshness` → `dbt build --select marts` → reconciliation/freshness checks. `retries=2`, `retry_exponential_backoff=True`, `execution_timeout` per task, `max_active_runs=1`, `catchup=True`, `on_failure_callback` → alert sink. Data interval passed to the CLI as `--batch-date`.
- [ ] `dags/iceberg_maintenance.py` (weekly): `rewrite_data_files`, `expire_snapshots`, `remove_orphan_files` + `docs/runbooks/iceberg-maintenance.md`.
- [ ] `tests/dags/test_dagbag.py`: no import errors; expected task ids and dependencies; every task has retries and a timeout; no top-level DB or network calls.
- [ ] `make demo` = `airflow dags test lakehouse_daily <fixture date>` then the sample report. `docs/runbooks/backfill.md` shows `airflow dags backfill` for a date range.
- [ ] Terraform `orchestration` module: MWAA environment, DAG and requirements bucket (versioned, KMS), execution role scoped to named ARNs.
**Done when:** `make demo` runs end to end through Airflow, a forced failure in one task retries then alerts, and the DagBag tests pass in CI.

## M10. Snowflake serving layer (optional run, validate-only infra)
- [ ] `infra/terraform/snowflake/`: `Snowflake-Labs/snowflake` provider pinned; database `LAKEHOUSE`, schemas `SILVER`/`GOLD`; warehouse `TRANSFORM_WH` (X-Small, `auto_suspend = 60`, `auto_resume = true`) with a resource monitor (credit quota, suspend at 100%); roles `TRANSFORMER` and `ANALYST` with least-privilege grants; masking policy on every `personal` column (generated from the classification JSON). `make tf-check` validates it.
- [ ] `lakehouse export-silver`: Silver → Parquet in `./exports/` (gitignored). `scripts/snowflake_load.sql`: `CREATE STAGE`, `PUT`, `COPY INTO SILVER.*` with `MATCH_BY_COLUMN_NAME`.
- [ ] dbt `snowflake` target builds the same marts; CI runs `dbt parse --target snowflake` with dummy env vars (no connection).
- [ ] Manual run on a Snowflake trial account (`make snowflake-build`): record Gold row counts (must equal the local build), run time and credits in `docs/BENCHMARK.md`. Do not commit credentials; use env vars.
**Done when:** Terraform validates, `dbt parse --target snowflake` passes in CI, and one real Snowflake run is documented with matching row counts.

## M10b. Databricks, FastAPI and an LLM agent (needed for the JPMC resume)
- [ ] **Databricks:** make `spark/session.py` work on Databricks Free Edition (Unity Catalog volume or workspace files for fixtures; Iceberg or Delta table format behind the same `merge_into` helper). Run `run-silver` and `dbt build` (dbt-databricks target) there once; record row counts matching the local build in `docs/BENCHMARK.md`, plus a screenshot of the job run.
- [ ] **FastAPI service (`src/lakehouse/api/`):** read-only endpoints over Gold (`/daily-trip-demand`, `/zone-hourly-demand`, `/oss-project-health`) with typed Pydantic response models, filtering, cursor pagination, input validation, OpenAPI docs and `/health`. Reads Gold via DuckDB/PyIceberg. `make api` runs it; Dockerfile included. Tests with FastAPI `TestClient`; ≥ 80% coverage; added to CI.
- [ ] **LLM agent (`src/lakehouse/agent/`):** answers business questions ("which borough had the most rainy-day trips last month?") by calling the FastAPI endpoints as tools. Guardrails: read-only tools only, allowlisted endpoints, max tool calls per question, no raw SQL from the model. Provider key from env var only; agent is optional and skipped in CI when no key is set, except for an offline eval suite with recorded tool-call fixtures (≥ 10 questions with expected answers) that runs in CI.
- [ ] README section and ADR-010 (why an API and a tool-calling agent on top of Gold, and the guardrails).
**Done when:** the Databricks run is documented with matching counts, the API passes its tests in CI, and the agent eval suite passes offline.

## M11. Portfolio polish
- [ ] README: one-paragraph pitch, architecture diagram, 60-second quick start, sample outputs, Airflow DAG screenshot, link to dbt docs lineage, "design decisions" summary linking ADRs, cost estimate (AWS + Snowflake).
- [ ] ADRs 001–009 written; runbooks: `schema-type-change.md`, `iceberg-maintenance.md`, `backfill.md`.
- [ ] `docs/BENCHMARK.md`: copy-on-write vs merge-on-read update timing on fixtures (honest, small-scale numbers).
- [ ] Pin the repo on GitHub; add topics (iceberg, pyspark, dbt, airflow, snowflake, terraform, data-engineering, aws-glue).
**Done when:** a reviewer can clone, run `make setup demo`, and read the outputs in under 10 minutes.

---

## Resume lines once M11 is done (replace bracketed numbers with real ones)
> **iceberg-lakehouse** · Python, PySpark, Apache Iceberg, dbt, Airflow, Snowflake, Terraform · github.com/<you>/iceberg-lakehouse
> - Built an open-source lakehouse that ingests 3 public sources ([N]M rows) through Bronze/Silver/Gold on Apache Iceberg, orchestrated by Airflow with retries, SLAs and backfills.
> - Modeled Gold in dbt with [N] tests and incremental merges, and built the same models on Snowflake with matching row counts.
> - Enforced column-level data classification in CI and defined AWS (Glue, MWAA, Lake Formation) and Snowflake infrastructure in Terraform, validated by tflint and Checkov.
