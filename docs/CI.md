# CI/CD

All quality gates run on every pull request and on pushes to `main`. `make ci` runs the same steps locally in the same order.

## Workflows

### `.github/workflows/ci.yml` (required for merge)

| Job | Steps | Fails when |
|---|---|---|
| `lint` | `ruff check`, `ruff format --check` | Any lint or format issue |
| `types` | `mypy --strict src/` | Any type error |
| `unit` | `pytest tests/unit --cov=src --cov-fail-under=80` | Test failure or coverage < 80% |
| `integration` | Set up Java 17, cache `.jars/`, `make setup`, `pytest tests/integration` | Any job, idempotency, resume or reconciliation test fails |
| `dbt` | Java 17, `make setup`, run Silver on fixtures, `dbt deps`, `dbt build --target local`, `dbt docs generate` (uploaded as artifact), `dbt parse --target snowflake` with dummy env vars | Any model or test fails, or marts don't parse for Snowflake |
| `airflow` | Install the `orchestration` group with the Airflow constraints file, `pytest tests/dags` | DAG import error, missing retries/timeouts, wrong dependencies |
| `governance` | `dbt parse`, then `make governance` | Unclassified column (Silver YAML or dbt `meta`), or `personal` column in Gold |
| `terraform` | `terraform fmt -check -recursive`, then for each root (`envs/dev`, `envs/prod`, `snowflake`): `init -backend=false`, `validate`; `tflint --recursive`; `checkov -d infra/terraform` | Any error or high-severity finding without a documented suppression |
| `secrets` | `gitleaks detect` | Any secret pattern in the diff or history |
| `demo` (on `main` only) | `make demo` (`airflow dags test lakehouse_daily`); upload `docs/sample-outputs/` as an artifact | Pipeline fails end to end |

Snowflake never runs in CI. `make snowflake-build` is a documented manual step with credentials from env vars only.

Use `concurrency` to cancel superseded runs on the same branch. Cache uv, the Iceberg jars and `dbt/dbt_packages`.

### `.github/workflows/deploy.yml` (present, disabled)
- Trigger: `workflow_dispatch` only, `environment: prod` with required reviewers.
- Auth: `aws-actions/configure-aws-credentials` with `role-to-assume` from the `github_oidc` module (no long-lived keys).
- Steps would run `terraform plan`, upload the plan, then `apply` after approval.
- The job has `if: false` and a comment explaining it exists to show the deployment design; it must never run.

## Branch protection (set in GitHub settings)
- Require `ci.yml` checks to pass and one approving review (self-review allowed for a solo repo, but keep the PR habit).
- Require linear history; no force pushes to `main`.

## Pre-commit (optional, local)
`ruff`, `ruff-format`, `mypy` on changed files, `terraform fmt`, `gitleaks`.
