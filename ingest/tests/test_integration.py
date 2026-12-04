"""PostgreSQL integration tests for `ingest` (requires a running Postgres instance)."""

from __future__ import annotations

import psycopg
import pytest

from ingest.config import Settings
from ingest.run import run_ingest


@pytest.mark.integration
def test_fixture_ingest_idempotent_against_postgres() -> None:
    settings = Settings.from_env().model_copy(update={"ingest_source": "fixture"})

    first = run_ingest(settings=settings)
    assert first > 0

    with psycopg.connect(settings.postgres_dsn) as conn, conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM raw.fx_rates WHERE source = 'frankfurter';")
        row = cur.fetchone()
        assert row is not None
        count_after_first = row[0]

    second = run_ingest(settings=settings)
    assert second == first

    with psycopg.connect(settings.postgres_dsn) as conn, conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM raw.fx_rates WHERE source = 'frankfurter';")
        row = cur.fetchone()
        assert row is not None
        count_after_second = row[0]

    assert count_after_second == count_after_first
