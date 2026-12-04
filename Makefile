.PHONY: help up down ingest dbt quality lint test demo

help: ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-12s %s\n", $$1, $$2}'

up: ## Start Postgres, run initial ingest + dbt, and launch Dagster
	docker compose up -d

down: ## Stop and remove containers
	docker compose down

ingest: ## Run the FX ingestion job
	docker compose run --rm ingest

dbt: ## Run dbt build (seeds, models, tests)
	docker compose run --rm dbt

quality: ## Run Soda Core data quality checks
	docker compose run --rm dagster-webserver python -m quality.run

lint: ## Run ruff linter across the repository
	ruff check .

test: ## Run unit tests (excluding live-DB integration tests)
	pytest -m "not integration"

demo: up ingest dbt quality ## Full end-to-end demo: start stack, ingest, dbt build, and quality checks
