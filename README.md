# Thai Economic Indicators ELT Pipeline (`thai-econ-pipeline`)

[![CI](https://github.com/DomeGitHub101/thai-econ-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/DomeGitHub101/thai-econ-pipeline/actions/workflows/ci.yml)

A production-style, containerized ELT data pipeline that ingests daily foreign exchange (FX) rates against the Thai Baht (`THB`), transforms them into analytics-ready daily and monthly marts with **dbt**, validates data quality with **Soda Core**, and orchestrates daily scheduled runs with **Dagster** on **PostgreSQL 16**.

---

## Problem Statement

Analysts, treasury teams, and economic researchers tracking Thai Baht (`THB`) movements against major currencies (`USD`, `EUR`, `JPY`, `CNY`, `GBP`) often rely on ad-hoc CSV downloads or fragile scripts that break on weekends, duplicate records on retries, and lack automated data quality checks.

`thai-econ-pipeline` solves this with an end-to-end, reproducible ELT pipeline featuring:
- **Zero-key default ingestion** via the Frankfurter (ECB) API, with optional **Bank of Thailand (BOT)** API support and an **offline fixture mode** for deterministic CI.
- **Idempotent incremental loads** into PostgreSQL 16.
- **Tested dimensional and fact models** in dbt with deterministic source precedence (`bot > frankfurter`).
- **Automated data quality gates** via Soda Core and dbt tests.
- **Scheduled orchestration** via Dagster (`08:00 Asia/Bangkok`) with Postgres-backed run storage.

---

## Architecture

```mermaid
flowchart LR
    API["Frankfurter / BOT API"] -->|"HTTP JSON (httpx + retry)"| Ingest["ingest/ (Python 3.12)"]
    Fixture["Offline Fixture JSON"] -->|"INGEST_SOURCE=fixture"| Ingest
    Ingest -->|"Idempotent UPSERT"| Raw["Postgres: raw.fx_rates"]
    Raw -->|"dbt staging"| Stg["Postgres: staging.stg_fx_rates"]
    Seed["dim_currency.csv"] -->|"dbt seed"| Dim["Postgres: marts.dim_currency"]
    Stg -->|"dbt marts"| Daily["Postgres: marts.fct_fx_daily"]
    Stg -->|"dbt marts"| Monthly["Postgres: marts.fct_fx_monthly"]
    Raw -->|"Soda Core"| Quality["quality/ (SodaCL)"]
    Monthly -->|"Soda Core"| Quality
    Dagster["orchestration/ (Dagster)"] -.->|"Schedules 08:00 BKK"| Ingest
    Dagster -.->|"dagster-dbt"| Daily
    Dagster -.->|"Asset Checks"| Quality
```

See [docs/architecture.md](docs/architecture.md) for a detailed architectural breakdown.

---

## Data Model

```mermaid
erDiagram
    RAW_FX_RATES {
        date rate_date PK
        char base_currency PK
        char quote_currency PK
        text source PK
        numeric rate
        timestamptz ingested_at
    }

    STG_FX_RATES {
        date rate_date PK
        char base_currency PK
        char quote_currency PK
        numeric rate
        text source
        timestamptz ingested_at
    }

    DIM_CURRENCY {
        char code PK
        text name_en
        text name_th
    }

    FCT_FX_DAILY {
        date rate_date PK
        char base_currency PK, FK
        char quote_currency PK
        numeric rate
        text source
        numeric dod_pct_change
    }

    FCT_FX_MONTHLY {
        date month PK
        char base_currency PK, FK
        numeric avg_rate
        numeric min_rate
        numeric max_rate
        numeric first_rate
        numeric last_rate
        int trading_days
        numeric mom_pct_change
    }

    RAW_FX_RATES ||--o| STG_FX_RATES : "deduplicates (bot > frankfurter)"
    STG_FX_RATES ||--|| FCT_FX_DAILY : "computes DoD %"
    STG_FX_RATES }o--|| FCT_FX_MONTHLY : "aggregates monthly"
    DIM_CURRENCY ||--o{ FCT_FX_DAILY : "describes"
    DIM_CURRENCY ||--o{ FCT_FX_MONTHLY : "describes"
```

---

## Quickstart

Bring up the full stack (PostgreSQL 16, initial ingest, dbt build, and Dagster UI on `http://localhost:3000`) in 3 commands:

```bash
cp .env.example .env
make demo
open http://localhost:3000   # Dagster Webserver UI
```

Useful `Makefile` targets:
- `make up` / `make down` — start or stop Docker Compose services
- `make ingest` — run incremental FX ingestion
- `make dbt` — run `dbt build` (seeds, models, and tests)
- `make quality` — run Soda Core data quality checks
- `make lint` / `make test` — run `ruff check .` and unit tests (`pytest -m "not integration"`)

---

## Project Structure

```text
thai-econ-pipeline/
├── .github/workflows/ci.yml   # GitHub Actions CI (lint/unit, live Postgres ELT, Docker smoke)
├── ingest/                    # Python 3.12 ingestion package (Frankfurter, BOT, offline fixture)
├── dbt/                       # dbt-postgres project (staging, marts, seeds, tests, docs)
├── quality/                   # Soda Core (soda-core-postgres) configuration & SodaCL checks
├── orchestration/             # Dagster + dagster-dbt assets, schedules, asset checks, Postgres storage
├── docs/
│   ├── architecture.md        # Detailed system architecture and design
│   └── runbook.md             # Backfills, BOT_API_TOKEN rotation, freshness troubleshooting
├── docker-compose.yml         # Local multi-container stack (Postgres 16, ingest, dbt, Dagster)
├── Makefile                   # Developer & demo shortcuts
├── CONTRACTS.md               # Cross-module data & CLI contracts
└── .env.example               # Environment variable template
```

---

## Design Decisions

1. **Idempotent Upserts:** `ingest/` writes to `raw.fx_rates` using `INSERT ... ON CONFLICT (rate_date, base_currency, quote_currency, source) DO UPDATE SET rate = EXCLUDED.rate, ingested_at = NOW()`. Re-running any date range or retrying a failed job never introduces duplicate rows.
2. **Incremental Loading with Safe Backfills:** By default, `python -m ingest.run` resumes from `MAX(rate_date) + 1 day` (falling back to `FX_START_DATE=2023-01-01` when empty), while `--start` and `--end` flags support targeted historical backfills.
3. **Deterministic Source Priority (`bot > frankfurter`):** `raw.fx_rates` preserves `source` in its primary key so multiple providers can coexist. `staging.stg_fx_rates` deduplicates each `(rate_date, base_currency, quote_currency)` by preferring official Bank of Thailand (`bot`) rates over ECB (`frankfurter`) reference rates.
4. **Offline Fixture Mode for CI:** Setting `INGEST_SOURCE=fixture` loads ~60 days of multi-currency sample data with `source = 'frankfurter'`, enabling full Postgres + dbt + Soda Core integration tests in CI without external network dependencies.

---

## Data Quality (Soda Core)

Data quality is enforced both inside dbt (`not_null`, `unique`, `relationships` to `dim_currency`, positive rate checks, and `min_rate <= avg_rate <= max_rate` assertions) and via **Soda Core** (`soda-core-postgres`) under `quality/` against two Postgres data sources (`thai_econ_raw` on schema `raw`, `thai_econ_marts` on schema `marts`) configured from `POSTGRES_*` environment variables in `quality/configuration.yml`:

- **`raw.fx_rates`** (`quality/checks/raw_fx_checks.yml`):
  - Non-empty table (`row_count > 0`)
  - No duplicate primary keys `(rate_date, base_currency, quote_currency, source)`
  - Plausible THB exchange rate range (`0.01 <= rate <= 1000`)
  - Freshness (`freshness(ingested_at) < 2d` — passes on fixture data ingested right before the check because `ingested_at` is stamped `NOW()` on upsert)
  - Continuity: no more than 3 consecutive missing weekdays per `base_currency` (custom SQL `generate_series` check)
- **`marts.fct_fx_monthly`** (`quality/checks/marts_fx_checks.yml`):
  - Non-empty table (`row_count > 0`)
  - No duplicates on `(month, base_currency)`
  - Plausible monthly average rate range (`0.01 <= avg_rate <= 1000`)

Run all checks (returns exit code `0` on pass, `1` on any failure/error):

```bash
python -m quality.run            # runs both raw and marts suites
python -m quality.run --suite raw
python -m quality.run --suite marts
# or via Docker Compose:
make quality
```

---

## Screenshots

### Dagster Global Asset Lineage (`ingest` → `dbt_staging` → `dbt_marts`)
All 5 assets materialized with 41/41 dbt & Soda Core asset checks passing:

![Dagster Asset Lineage](docs/images/dagster-lineage.png)

### Dagster Pipeline Run & Soda Core Asset Check Verification
End-to-end execution (`5 assets`, `41 checks`, `RUN_SUCCESS`) including live Soda Core quality verification on `raw.fx_rates` and `marts.fct_fx_monthly`:

![Dagster Run Success](docs/images/dagster-run.png)

---

## Roadmap

- [ ] Add additional Thai macroeconomic indicators (CPI inflation, policy interest rate, GDP) from BOT API.
- [ ] Add BI dashboard layer (Metabase / Evidence.dev) connected to `marts.fct_fx_daily` and `marts.fct_fx_monthly`.
- [ ] Add Slack / Discord alerting sensor in Dagster for Soda Core check failures.
- [ ] Add Thai bank holiday calendar seed to refine weekday gap detection during long holidays (e.g., Songkran).

---

## สรุปโปรเจกต์ภาษาไทย

**`thai-econ-pipeline`** คือโปรเจกต์ Data Engineering แบบ **ELT Pipeline** ครบวงจรสำหรับดึง แปลง และตรวจสอบคุณภาพข้อมูลอัตราแลกเปลี่ยนเงินตราต่างประเทศเทียบเงินบาท (`THB`) ได้แก่ `USD`, `EUR`, `JPY`, `CNY` และ `GBP` โดยมีองค์ประกอบหลักดังนี้:

- **Ingestion (`ingest/`):** ดึงข้อมูลอัตราแลกเปลี่ยนรายวันจาก Frankfurter API (ค่าเริ่มต้น ไม่ต้องใช้ API Key) รองรับการเชื่อมต่อ Bank of Thailand (BOT) API และโหมด Offline Fixture สำหรับการทดสอบใน CI พร้อมการเขียนข้อมูลแบบ **Incremental** และ **Idempotent Upsert** ลง PostgreSQL 16 (`raw.fx_rates`)
- **Transformation (`dbt/`):** แปลงข้อมูลผ่านชั้น `staging` (`stg_fx_rates` ที่จัดลำดับความสำคัญของแหล่งข้อมูล `bot > frankfurter`) ไปสู่ชั้น `marts` ได้แก่ `dim_currency`, `fct_fx_daily` (คำนวณการเปลี่ยนแปลงรายวัน DoD %) และ `fct_fx_monthly` (สรุปค่าเฉลี่ย ต่ำสุด สูงสุด และ MoM %) พร้อม dbt tests
- **Data Quality (`quality/`):** ตรวจสอบคุณภาพข้อมูลอัตโนมัติด้วย **Soda Core** ทั้งจำนวนแถว ความซ้ำซ้อน ช่วงค่าของอัตราแลกเปลี่ยน ความสดใหม่ของข้อมูล และช่องว่างของวันทำการ
- **Orchestration & CI (`orchestration/`, `.github/`):** จัดตารางรันอัตโนมัติทุกวันเวลา `08:00 น. (Asia/Bangkok)` ด้วย **Dagster** และมี **GitHub Actions CI** ทดสอบตั้งแต่ Lint, Unit Test, Integration ELT บน Postgres 16 จริง ไปจนถึง Docker Compose build
