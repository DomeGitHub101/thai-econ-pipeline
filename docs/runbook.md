# Operations Runbook — `thai-econ-pipeline`

This runbook covers common operational tasks: historical backfills, API token rotation, and troubleshooting freshness or holiday/weekend alerts.

---

## 1. Backfilling Historical Dates

The ingestion job is incremental by default (`MAX(rate_date) + 1 day` to today), and all writes are idempotent upserts on `(rate_date, base_currency, quote_currency, source)`. You can safely re-run any historical range without creating duplicates.

### Using Docker Compose

```bash
# Backfill a specific date range (e.g., full year 2024)
docker compose run --rm ingest python -m ingest.run --start 2024-01-01 --end 2024-12-31

# Rebuild dbt marts and re-verify data quality
docker compose run --rm dbt
make quality
```

### Running Locally (Virtual Environment)

```bash
export POSTGRES_HOST=localhost
export POSTGRES_PORT=5432
export POSTGRES_DB=econ
export POSTGRES_USER=econ_user
export POSTGRES_PASSWORD=your_local_password

python -m ingest.run --start 2024-01-01 --end 2024-12-31
cd dbt && dbt build --profiles-dir . && cd ..
python -m quality.run
```

### Backfilling with Fixture Data (Offline)

```bash
INGEST_SOURCE=fixture python -m ingest.run
```

> **Note:** Fixture data writes with `source = 'frankfurter'`. Re-running live `frankfurter` ingestion for overlapping dates will cleanly overwrite fixture values with live rates via the `ON CONFLICT DO UPDATE` clause.

---

## 2. Rotating `BOT_API_TOKEN` (Bank of Thailand API)

By default, the pipeline uses the keyless `frankfurter` source. If you enable the Bank of Thailand (`INGEST_SOURCE=bot`) source:

1. **Generate a new token** in the Bank of Thailand API Portal.
2. **Update your local `.env` file** (never commit `.env` to git):
   ```env
   INGEST_SOURCE=bot
   BOT_API_TOKEN=<new_token_value>
   ```
3. **Restart Dagster services** so the webserver and daemon pick up the updated environment variable:
   ```bash
   docker compose up -d --force-recreate dagster-webserver dagster-daemon
   ```
4. **Verify connectivity** with a short date window:
   ```bash
   docker compose run --rm ingest python -m ingest.run --start 2025-01-02 --end 2025-01-06
   ```
5. **Revoke the old token** in the BOT API Portal after confirming the test run succeeds.

> **Fallback option:** If the BOT API is temporarily unavailable or a token expires unexpectedly, switch `INGEST_SOURCE=frankfurter` in `.env` and restart Dagster. Downstream dbt models automatically handle both sources (`bot > frankfurter`).

---

## 3. Troubleshooting Freshness & Weekend / Holiday Gaps

FX markets do not publish official reference rates on weekends (Saturday–Sunday) or public holidays (ECB TARGET2 holidays for Frankfurter; Thai bank holidays for BOT).

### Symptom A: dbt Source Freshness Warning or Error
- **Threshold:** `sources.yml` configures `warn_after: 2 days` and `error_after: 5 days` on `raw.fx_rates`.
- **Expected behavior on weekends:** On Monday morning before the `08:00 Asia/Bangkok` run completes, the latest `rate_date` is Friday (2–3 days old). A `WARN` over a long holiday weekend (e.g., Songkran or New Year) is normal.
- **Action if `ERROR` (> 5 days stale):**
  1. Check Dagster UI (`http://localhost:3000`) -> **Runs** for failed `daily_fx_pipeline` executions.
  2. Inspect `dagster-daemon` logs:
     ```bash
     docker compose logs --tail=100 dagster-daemon
     ```
  3. Trigger a manual ingestion run to test upstream API availability:
     ```bash
     docker compose run --rm ingest
     ```

### Symptom B: Soda Core Missing Weekdays Check Failure (> 3 Consecutive Weekdays)
- **Check rule:** `quality/` flags any currency in `raw.fx_rates` missing more than 3 consecutive weekdays.
- **Cause 1 — Extended Holiday (e.g., Songkran / Golden Week):** Confirm whether the source central bank was closed for 4+ consecutive weekdays. If confirmed, the gap is legitimate until the next business day's rate is published.
- **Cause 2 — Partial Ingestion Failure:** Run an explicit backfill covering the missing week:
  ```bash
  docker compose run --rm ingest python -m ingest.run --start YYYY-MM-DD --end YYYY-MM-DD
  make dbt
  make quality
  ```

### Symptom C: Soda Core Freshness Failure
- **Check rule:** Validates that `ingested_at` in `raw.fx_rates` is recent.
- **Cause:** The ingestion job has not run recently, or the schedule is paused in Dagster.
- **Resolution:** Ensure the `daily_fx_pipeline` schedule is toggled **ON** in Dagster UI (`http://localhost:3000/overview/schedules`), or run `make ingest && make quality`.

---

## 4. Common Recovery Commands

| Scenario | Command |
|---|---|
| Check container health | `docker compose ps` |
| Inspect Postgres row counts | `docker compose exec postgres psql -U econ_user -d econ -c "SELECT source, COUNT(*), MIN(rate_date), MAX(rate_date) FROM raw.fx_rates GROUP BY source;"` |
| Reset local database completely | `docker compose down -v && make demo` |
| Re-run only dbt tests | `docker compose run --rm dbt dbt test --profiles-dir /app` |
