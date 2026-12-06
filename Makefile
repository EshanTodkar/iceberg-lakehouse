.PHONY: setup lint type test test-int dbt-build dbt-docs airflow dag-test governance \
        snowflake-build tf-check demo ci

# Targets marked "stub" are filled in by the milestone named next to them.

setup: ## install dependencies and download the pinned Iceberg runtime jar into .jars/
	uv sync --frozen --group dev --group orchestration
	uv run python scripts/download_jars.py

lint:
	uv run ruff check .
	uv run ruff format --check .

type:
	uv run mypy --strict src/

test:
	uv run pytest tests/unit --cov=src --cov-fail-under=80

test-int:
	uv run pytest tests/integration

dbt-build: ## stub until M5
	@echo "dbt-build: dbt project arrives in M5"

dbt-docs: ## stub until M5
	@echo "dbt-docs: dbt project arrives in M5"

airflow: ## stub until M9
	@echo "airflow: DAGs arrive in M9"

dag-test: ## stub until M9
	@echo "dag-test: DAGs arrive in M9"

governance: ## stub until M7
	@echo "governance: classification check arrives in M7"

snowflake-build: ## stub until M10 (optional, manual)
	@echo "snowflake-build: Snowflake target arrives in M10"

tf-check: ## stub until M8
	@echo "tf-check: Terraform arrives in M8"

demo: ## stub until M9
	@echo "demo: end-to-end pipeline arrives in M9"

# Same order as .github/workflows/ci.yml
ci: lint type test test-int dbt-build dag-test governance tf-check
