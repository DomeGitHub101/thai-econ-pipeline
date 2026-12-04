"""PostgreSQL persistence layer for `raw.fx_rates`."""

from __future__ import annotations

import logging
from collections.abc import Sequence
from datetime import date
from typing import Protocol

import psycopg

from ingest.models import FxRateRecord

logger = logging.getLogger(__name__)

CREATE_SCHEMA_SQL = "CREATE SCHEMA IF NOT EXISTS raw;"

CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS raw.fx_rates (
    rate_date      DATE           NOT NULL,
    base_currency  CHAR(3)        NOT NULL,
    quote_currency CHAR(3)        NOT NULL DEFAULT 'THB',
    rate           NUMERIC(18, 6) NOT NULL,
    source         TEXT           NOT NULL,
    ingested_at    TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    PRIMARY KEY (rate_date, base_currency, quote_currency, source)
);
"""

SELECT_MAX_DATE_SQL = """
SELECT MAX(rate_date)
FROM raw.fx_rates
WHERE source = %s;
"""

UPSERT_FX_RATE_SQL = """
INSERT INTO raw.fx_rates (rate_date, base_currency, quote_currency, rate, source, ingested_at)
VALUES (%s, %s, %s, %s, %s, NOW())
ON CONFLICT (rate_date, base_currency, quote_currency, source)
DO UPDATE SET
    rate = EXCLUDED.rate,
    ingested_at = NOW();
"""


class FxRepository(Protocol):
    """Persistence contract for `raw.fx_rates` (allows in-memory test doubles)."""

    def ensure_schema_and_table(self) -> None: ...

    def get_max_rate_date(self, source: str) -> date | None: ...

    def upsert_rates(self, records: Sequence[FxRateRecord]) -> int: ...


class PostgresFxRepository:
    """PostgreSQL implementation of `FxRepository` using psycopg3."""

    def __init__(self, dsn: str) -> None:
        self._dsn = dsn

    def _connect(self) -> psycopg.Connection:
        return psycopg.connect(self._dsn)

    def ensure_schema_and_table(self) -> None:
        """Create `raw` schema and `raw.fx_rates` table if they do not exist."""
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(CREATE_SCHEMA_SQL)
            cur.execute(CREATE_TABLE_SQL)
        logger.info("Ensured schema raw and table raw.fx_rates exist")

    def get_max_rate_date(self, source: str) -> date | None:
        """Return the latest `rate_date` stored for `source`, or None if empty."""
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(SELECT_MAX_DATE_SQL, (source,))
            row = cur.fetchone()
        return row[0] if row and row[0] is not None else None

    def upsert_rates(self, records: Sequence[FxRateRecord]) -> int:
        """Idempotently upsert FX rate records into `raw.fx_rates`."""
        if not records:
            logger.info("No FX rate records to upsert")
            return 0

        params = [
            (r.rate_date, r.base_currency, r.quote_currency, r.rate, r.source)
            for r in records
        ]
        with self._connect() as conn, conn.cursor() as cur:
            cur.executemany(UPSERT_FX_RATE_SQL, params)

        logger.info("Upserted %d FX rate records into raw.fx_rates", len(params))
        return len(params)
