# Shared Contracts — `thai-econ-pipeline`

> **Governance:** This file defines the shared interfaces across all modules (`ingest/`, `dbt/`, `quality/`, `orchestration/`, and CI/Docker). Workers MUST follow these contracts. Any contract change goes through the coordinator only.

## 1. Database & Schemas

- **Engine:** PostgreSQL 16
- **Database:** `econ`
- **Schemas:**
  - `raw` — landing tables written by `ingest/`
  - `staging` — dbt staging models (`stg_*`, seeds like `dim_currency` or in `marts` as configured; see Section 5)
  - `marts` — dbt mart models (`dim_currency`, `fct_fx_daily`, `fct_fx_monthly`)

## 2. Environment Variables

All services read configuration from environment variables (defaults shown for local Docker Compose; see `.env.example`):

| Variable | Required | Default | Description |
|---|---|---|---|
| `POSTGRES_HOST` | Yes | `postgres` (or `localhost` locally) | Postgres hostname |
| `POSTGRES_PORT` | Yes | `5432` | Postgres port |
| `POSTGRES_DB` | Yes | `econ` | Postgres database name |
| `POSTGRES_USER` | Yes | `econ_user` | Postgres user |
| `POSTGRES_PASSWORD` | Yes | — | Postgres password |
| `INGEST_SOURCE` | No | `frankfurter` | One of `frankfurter`, `bot`, `fixture` |
| `BOT_API_TOKEN` | Only if `INGEST_SOURCE=bot` | `""` | Bank of Thailand API token |
| `FX_BASES` | No | `USD,EUR,JPY,CNY,GBP` | Comma-separated 3-letter ISO currency codes |
| `FX_START_DATE` | No | `2023-01-01` | Default backfill start date (`YYYY-MM-DD`) when `raw.fx_rates` is empty |

## 3. Raw Landing Table (`raw.fx_rates`)

Created automatically by `ingest/` (`CREATE SCHEMA IF NOT EXISTS raw; CREATE TABLE IF NOT EXISTS raw.fx_rates ...`):

```sql
CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.fx_rates (
    rate_date      DATE           NOT NULL,
    base_currency  CHAR(3)        NOT NULL,
    quote_currency CHAR(3)        NOT NULL DEFAULT 'THB',
    rate           NUMERIC(18, 6) NOT NULL,
    source         TEXT           NOT NULL,
    ingested_at    TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    PRIMARY KEY (rate_date, base_currency, quote_currency, source)
);
```

- `quote_currency` is always `'THB'`.
- `rate` represents THB per 1 unit of `base_currency` (e.g., `USD -> THB ≈ 34.500000`, `JPY -> THB ≈ 0.230000`).
- `source` values: `'frankfurter'`, `'bot'`, or `'fixture'` (when loaded from `ingest/fixtures/fx_sample.json`, `source` is `'frankfurter'` or `'fixture'` — **Contract:** fixture rows use `source = 'frankfurter'` so downstream dbt source priority `bot > frankfurter` and tests work identically to live data).

## 4. Ingest CLI Contract

- **Command:** `python -m ingest.run [--start YYYY-MM-DD] [--end YYYY-MM-DD]`
- **Defaults:**
  - `--start`: incremental from `MAX(rate_date) + 1 day` in `raw.fx_rates` (filtered by active `source` or overall max; if table is empty, falls back to `FX_START_DATE`, default `2023-01-01`).
  - `--end`: today's date (`YYYY-MM-DD`, UTC or Asia/Bangkok).
  - When `INGEST_SOURCE=fixture`, reads `ingest/fixtures/fx_sample.json` (≈60 days, 5 currencies: `USD,EUR,JPY,CNY,GBP`) without network calls; `--start` / `--end` filter the fixture dates if provided, otherwise loads all fixture rows.
- **Idempotency:** Upsert via `INSERT ... ON CONFLICT (rate_date, base_currency, quote_currency, source) DO UPDATE SET rate = EXCLUDED.rate, ingested_at = NOW()`. Running twice with the same inputs produces the exact same row count.
- **Exit code:** `0` on success, non-zero on error.
- **Python importability:** Also expose a callable entrypoint (e.g., `ingest.run.run_ingest(start_date=None, end_date=None) -> int`) so `orchestration/` can invoke it cleanly or via subprocess.

## 5. dbt Contract (`dbt/`)

- **Project name:** `thai_econ`
- **Profile name:** `thai_econ` in `dbt/profiles.yml` reading `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD`.
- **Schemas:**
  - `staging`: `stg_fx_rates` (deduped by `(rate_date, base_currency, quote_currency)`, preferring source priority `bot` > `frankfurter` > any other)
  - `marts`:
    - `dim_currency` (seed CSV: `code`, `name_en`, `name_th` covering at least `USD`, `EUR`, `JPY`, `CNY`, `GBP`, `THB`)
    - `fct_fx_daily` (`rate_date`, `base_currency`, `quote_currency`, `rate`, `source`, day-over-day `%` change)
    - `fct_fx_monthly` (`month`, `base_currency`, `avg_rate`, `min_rate`, `max_rate`, `first_rate`, `last_rate`, `trading_days`, `mom_pct_change`)
- **Command:** `dbt build --profiles-dir /app` (or `--profiles-dir .` inside `dbt/`). Must pass on fixture data.

## 6. Quality Contract (`quality/`)

- **Engine:** Soda Core (`soda-core-postgres`) checking:
  - `raw.fx_rates` (row_count > 0, no duplicates on PK, rate between 0.01 and 1000, freshness, no missing weekdays > 3 consecutive)
  - `marts.fct_fx_monthly` (row_count > 0, no duplicates on `(month, base_currency)`, `avg_rate` between 0.01 and 1000)
- **CLI Command:** `python -m quality.run`
  - Reads Postgres connection from `POSTGRES_*` env vars.
  - Returns exit code `0` when all checks pass, non-zero on any check failure or error.
  - Also exposes a callable `quality.run.run_checks() -> bool` (or structured result) so `orchestration/` can invoke it cleanly.

## 7. Orchestration Contract (`orchestration/`)

- **Engine:** Dagster + `dagster-dbt`
- **Assets:**
  - `raw_fx_rates` — runs ingest
  - dbt assets — loaded from `dbt/` via `dagster-dbt`
  - Asset checks — runs Soda checks from `quality/`
- **Job & Schedule:**
  - Job `daily_fx_pipeline`
  - Schedule running daily at `08:00` `Asia/Bangkok`
  - Retry policy configured on assets/ops
- **Webserver:** Exposed on port `3000`.
- **Run storage:** `dagster.yaml` configured to use Postgres (`POSTGRES_*` env vars).

## 8. Runtime, Packaging & Tooling

- **Python:** 3.12
- **Dependencies:** Managed per folder via `pyproject.toml` (`ingest/pyproject.toml`, `dbt/pyproject.toml` if needed, `quality/pyproject.toml`, `orchestration/pyproject.toml`).
- **Linter:** `ruff` (`ruff check .` from repo root must pass with 0 errors).
- **Tests:** `pytest -m "not integration"` from repo root or per package must pass without requiring a live database or network. Integration tests requiring Postgres are marked `@pytest.mark.integration`.

## 9. Folder Ownership

| Path | Owner |
|---|---|
| `ingest/` | `@ingest` |
| `dbt/` | `@dbt` |
| `quality/` | `@quality` |
| `orchestration/` | `@orchestration` |
| `.github/`, `docs/`, `README.md`, `docker-compose.yml`, `Makefile` | `@ci-docs` |
| `CONTRACTS.md`, `.env.example`, `.gitignore`, `LICENSE` | Coordinator only |
