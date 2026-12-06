# iceberg-lakehouse

A portfolio-grade reference implementation of an AWS-style data lakehouse built on Apache Iceberg, PySpark, dbt, Airflow and Terraform, with Snowflake as an optional serving warehouse. It runs entirely on a laptop and in GitHub Actions. The Terraform describes how it would deploy to AWS and Snowflake, but nothing is ever applied.

Read these before starting any task:
- `docs/REQUIREMENTS.md`: what the system must do, and the acceptance criteria.
- `docs/ARCHITECTURE.md`: layers, components, data model, design decisions.
- `docs/PLAN.md`: milestones in order. Work on one milestone at a time and tick off its checklist.
- `docs/CI.md`: the quality gates every change must pass.

## Ground rules (non-negotiable)

1. **Clean room.** This is an original project built from public documentation and public data. Never reference, recreate or describe any employer's systems, code, table names, schemas, configs, tickets or internal documents. If a task seems to require that, stop and ask.
2. **No secrets in the repo.** Tokens come from environment variables (`GITHUB_TOKEN` is optional). `.env` is gitignored. Never print a token.
3. **Never run `terraform apply`** or any command that creates cloud resources. Terraform is validated only: `fmt`, `init -backend=false`, `validate`, `tflint`, `checkov`.
4. **Local first.** Everything must run with `make demo` on a laptop with Python, Java 17 and no cloud account. Snowflake is optional and never required by CI or `make demo`; Snowflake credentials come only from environment variables.
5. **Small, reviewable changes.** One milestone task per branch and pull request. Update docs in the same PR as the code they describe.

## Tech stack

- Python 3.11, managed with `uv` (`pyproject.toml` is the single source of truth for dependencies).
- PySpark 3.5 with the Iceberg Spark runtime; local Hadoop catalog in `./warehouse` (gitignored). The same jobs read an AWS Glue catalog when `LAKEHOUSE_ENV=aws` (code path exists, never exercised in CI).
- DuckDB and PyIceberg for quick reads and the sample-output report.
- `httpx` for API ingestion, `pydantic` v2 for config and record models, `structlog` for JSON logs.
- dbt Core with `dbt-spark` (`method: session`, in-process PySpark, `file_format: iceberg`) for all Gold models; `dbt-snowflake` for the optional `snowflake` target. dbt project lives in `dbt/`.
- Apache Airflow 2.10+ (latest stable 2.x at build time; installed with the official constraints file into the `orchestration` uv dependency group) for orchestration. `airflow dags test` drives `make demo`.
- Testing: `pytest`, `chispa` (Spark DataFrame asserts), `pytest-cov`, `respx` (HTTP mocking), dbt tests (generic + singular), Airflow DagBag tests.
- Lint and types: `ruff` (lint and format), `mypy --strict` on `src/`.
- Databricks Free Edition (optional run target, milestone M10b): same PySpark jobs; `dbt-databricks` target.
- FastAPI + Pydantic for the read-only Gold API (`src/lakehouse/api/`); an optional LLM tool-calling agent (`src/lakehouse/agent/`) over that API, provider key from env vars only, offline eval suite in CI.
- Infra: Terraform >= 1.6 with the AWS provider and the `Snowflake-Labs/snowflake` provider, `tflint`, `checkov`.
- Pin versions to the latest stable release at build time; record them in `pyproject.toml` and `infra/terraform/versions.tf`.

## Repository layout

```
src/lakehouse/
  config/        pydantic models + loader for sources/*.yaml, tables/*.yaml
  sources/       one YAML per source (connection, schedule, watermark, schema hints)
  tables/        one YAML per Silver/Gold table (keys, columns, classification, checks)
  ingest/        http client (retry, backoff, rate limit), base extractor, nyc_tlc, open_meteo, github
  spark/         session factory (local vs aws catalog), Iceberg helpers (merge, maintenance)
  jobs/          bronze_to_silver (generic, config-driven); Gold lives in dbt/, not here
  quality/       checks (not-null, unique, ranges, accepted values), reconciliation, rejects
  governance/    classification registry + CI check that every column is classified
  observability/ freshness SLA checks, run log, alert sink (stdout or webhook)
  cli.py         `lakehouse <command>` entry point (typer)
dags/            Airflow DAGs (lakehouse_daily.py, iceberg_maintenance.py); thin: they call the CLI / dbt
dbt/             dbt project: models/staging (views over Silver), models/marts (Gold), tests, macros, profiles.yml (local + snowflake targets, env vars only)
tests/           unit/, integration/, fixtures/ (small checked-in samples, < 5 MB total)
infra/terraform/ modules/* and envs/{dev,prod}; snowflake/ (separate root module, validate-only)
docs/            requirements, architecture, plan, CI, ADRs, runbooks
```

## Commands

- `make setup`: install dependencies with uv, download Iceberg runtime jars into `.jars/`.
- `make lint` / `make type` / `make test` / `make test-int`
- `make dbt-build`: `dbt build --target local` (models + tests). `make dbt-docs`: generate dbt docs into `docs/dbt/`.
- `make airflow`: run `airflow standalone` locally on port 8080. `make dag-test`: DagBag integrity tests.
- `make snowflake-build` (optional): `dbt build --target snowflake` against a Snowflake account from env vars.
- `make tf-check`: fmt, init -backend=false, validate, tflint, checkov for every env.
- `make demo`: `airflow dags test lakehouse_daily` on fixture data end to end (ingest → Silver → dbt Gold → checks) and write `docs/sample-outputs/`.
- `make ci`: everything CI runs, in the same order.

## Conventions

- Layers are `bronze`, `silver`, `gold`, plus `ops` for pipeline state. Namespaces map 1:1 to Iceberg namespaces.
- Every Bronze row carries `_source`, `_batch_id`, `_ingested_at`, `_source_file` or `_request_url`.
- Silver writes are idempotent `MERGE INTO` on declared business keys. Re-running a batch never duplicates rows.
- Rejected rows go to `silver._rejects` with the failed rule name. They are never silently dropped.
- New sources and Silver tables are added by YAML config, not by new job code.
- Gold is SQL in dbt. Every Gold model has a `schema.yml` with descriptions, `unique`/`not_null` tests on its grain, and `meta.classification` per column. Use dbt cross-database macros so models compile on both Spark and Snowflake.
- DAGs hold no business logic: each task calls `lakehouse <command>` or `dbt`. Every task sets `retries` and `execution_timeout`.
- All functions are typed. Public functions get a one-line docstring. No print statements; use the logger.
- Tests live next to the behaviour they prove: every bug fix starts with a failing test.
