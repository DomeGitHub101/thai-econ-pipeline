# Architecture — `thai-econ-pipeline`

This document describes the system architecture, data layers, orchestration model, and operational design decisions for the Thai Economic Indicators ELT Pipeline.

## 1. High-Level Data Flow

```mermaid
flowchart LR
    API["Frankfurter / BOT API"] -->|"HTTP JSON (httpx + retry)"| Ingest["ingest/ (Python 3.12)"]
    Fixture["ingest/fixtures/fx_sample.json"] -->|"Offline CI / Demo"| Ingest
    Ingest -->|"Idempotent UPSERT"| Raw["Postgres: raw.fx_rates"]
    Raw -->|"dbt staging"| Staging["Postgres: staging.stg_fx_rates"]
    Seed["dbt/seeds/dim_currency.csv"] -->|"dbt seed"| Dim["Postgres: marts.dim_currency"]
    Staging -->|"dbt marts"| Daily["Postgres: marts.fct_fx_daily"]
    Staging -->|"dbt marts"| Monthly["Postgres: marts.fct_fx_monthly"]
    Raw -->|"Soda Core"| Quality["quality/ (SodaCL Checks)"]
    Monthly -->|"Soda Core"| Quality
    Dagster["orchestration/ (Dagster + dagster-dbt)"] -.->|"Schedules & Monitors"| Ingest
    Dagster -.->|"Materializes"| Daily
    Dagster -.->|"Runs Asset Checks"| Quality
```

## 2. Warehouse Layers (PostgreSQL 16 — Database `econ`)

| Schema | Table / Model | Materialization | Responsibility |
|---|---|---|---|
| `raw` | `raw.fx_rates` | Table (managed by `ingest/`) | Raw daily FX rates quoted against `THB`, keyed by `(rate_date, base_currency, quote_currency, source)` |
| `staging` | `staging.stg_fx_rates` | View / Table (dbt) | Typed, cleaned, and deduplicated daily rates with deterministic source precedence (`bot > frankfurter > other`) |
| `marts` | `marts.dim_currency` | Seed table (dbt) | Reference dimension with ISO 4217 currency codes, English names, and Thai names (`USD, EUR, JPY, CNY, GBP, THB`) |
| `marts` | `marts.fct_fx_daily` | Table (dbt) | Daily THB exchange rates enriched with day-over-day percentage change (`dod_pct_change`) |
| `marts` | `marts.fct_fx_monthly` | Table (dbt) | Monthly aggregates (`avg_rate`, `min_rate`, `max_rate`, `first_rate`, `last_rate`, `trading_days`) and month-over-month percentage change (`mom_pct_change`) |

A custom `generate_schema_name` dbt macro ensures models land directly in `staging` and `marts` rather than prefixed schemas such as `public_staging`.

## 3. Ingestion Design (`ingest/`)

- **Sources:**
  - `frankfurter` (default): Free, keyless ECB reference rates via the Frankfurter API, quoting `USD`, `EUR`, `JPY`, `CNY`, and `GBP` against `THB`.
  - `bot` (optional): Bank of Thailand (BOT) official daily exchange rate API authenticated via `BOT_API_TOKEN`.
  - `fixture`: Offline JSON dataset (`ingest/fixtures/fx_sample.json`, ~60 days across 5 currencies) emitting `source = 'frankfurter'` so CI and unit/integration tests execute deterministically without network access.
- **Incremental Loading:** By default, `python -m ingest.run` queries `MAX(rate_date) + 1 day` from `raw.fx_rates` (falling back to `FX_START_DATE`, default `2023-01-01`, on an empty table) up to today. Explicit `--start` and `--end` flags override the window for backfills.
- **Idempotency:** Writes use PostgreSQL `INSERT ... ON CONFLICT (rate_date, base_currency, quote_currency, source) DO UPDATE SET rate = EXCLUDED.rate, ingested_at = NOW()`. Re-running the same date range updates values in place without creating duplicate rows.
- **Validation & Resilience:** Incoming payloads are validated with Pydantic models; HTTP requests use `httpx` with retry/backoff and structured logging.

## 4. Transformation & Source Priority (`dbt/`)

When both `bot` and `frankfurter` rows exist for the same `(rate_date, base_currency, quote_currency)`, `staging.stg_fx_rates` deduplicates using `ROW_NUMBER()` ordered by source priority:

1. `bot` (Bank of Thailand official reference rate)
2. `frankfurter` (ECB reference rate)
3. Any other source

Downstream marts (`fct_fx_daily`, `fct_fx_monthly`) consume `stg_fx_rates`, guaranteeing a single canonical rate per currency per trading day.

## 5. Data Quality (`quality/`)

Quality validation is enforced at two layers:
1. **dbt Tests:** `not_null`, `unique` / `dbt_utils.unique_combination_of_columns`, `relationships` to `dim_currency`, positive rate checks, and a singular test asserting `min_rate <= avg_rate <= max_rate` in `fct_fx_monthly`.
2. **Soda Core (`soda-core-postgres`):** Executed via `python -m quality.run` and as Dagster asset checks, validating row counts, primary-key uniqueness, rate bounds (`0.01` to `1000`), ingestion freshness, and weekday continuity (no gap exceeding 3 consecutive weekdays).

## 6. Orchestration (`orchestration/`)

- **Dagster + `dagster-dbt`:** Models the full ELT dependency graph: `raw_fx_rates` -> dbt assets (`stg_fx_rates`, `dim_currency`, `fct_fx_daily`, `fct_fx_monthly`) -> Soda Core asset checks.
- **Schedule:** `daily_fx_pipeline` runs daily at `08:00` `Asia/Bangkok` with retry policies attached to assets/ops.
- **Persistence:** `dagster.yaml` configures `PostgresRunStorage`, `PostgresEventLogStorage`, and `PostgresScheduleStorage` backed by the shared PostgreSQL 16 instance.

## 7. Container & CI Topology

- **Docker Compose:** Runs `postgres` (with `pg_isready` healthcheck), one-shot `ingest` and `dbt` services, plus `dagster-webserver` (port `3000`) and `dagster-daemon`.
- **GitHub Actions (`.github/workflows/ci.yml`):**
  - `lint-and-unit`: Runs `ruff check .` and `pytest -m "not integration"` on Python 3.12.
  - `integration-elt`: Spins up a live Postgres 16 service container, runs fixture ingestion twice to assert idempotent row counts, executes `dbt deps && dbt build --profiles-dir .`, and runs `python -m quality.run`.
  - `docker-smoke`: Validates `docker compose config --quiet` and builds all Docker images.
