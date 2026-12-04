"""Unit tests for incremental date logic, idempotent upserts, and CLI entrypoint."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import date
from decimal import Decimal

import pytest

from ingest.config import Settings
from ingest.db import CREATE_SCHEMA_SQL, CREATE_TABLE_SQL, UPSERT_FX_RATE_SQL
from ingest.models import FxRateRecord
from ingest.run import main, resolve_date_window, run_ingest


class FakeFxRepository:
    """In-memory repository mirroring `raw.fx_rates` PK upsert semantics."""

    def __init__(self, initial: Sequence[FxRateRecord] = ()) -> None:
        self.schema_ensured = False
        self.rows: dict[tuple[date, str, str, str], FxRateRecord] = {}
        for rec in initial:
            self.rows[self._key(rec)] = rec

    @staticmethod
    def _key(rec: FxRateRecord) -> tuple[date, str, str, str]:
        return (rec.rate_date, rec.base_currency, rec.quote_currency, rec.source)

    def ensure_schema_and_table(self) -> None:
        self.schema_ensured = True

    def get_max_rate_date(self, source: str) -> date | None:
        dates = [rec.rate_date for rec in self.rows.values() if rec.source == source]
        return max(dates) if dates else None

    def upsert_rates(self, records: Sequence[FxRateRecord]) -> int:
        for rec in records:
            self.rows[self._key(rec)] = rec
        return len(records)


class FakeSource:
    def __init__(self, records: list[FxRateRecord], db_source_name: str = "frankfurter") -> None:
        self._records = records
        self._db_source_name = db_source_name
        self.calls: list[tuple[date | None, date | None, list[str]]] = []

    @property
    def db_source_name(self) -> str:
        return self._db_source_name

    def fetch(
        self,
        start_date: date | None,
        end_date: date | None,
        bases: Sequence[str],
    ) -> list[FxRateRecord]:
        self.calls.append((start_date, end_date, list(bases)))
        return list(self._records)


def test_ddl_and_upsert_sql_match_contract() -> None:
    assert "CREATE SCHEMA IF NOT EXISTS raw" in CREATE_SCHEMA_SQL
    assert "CREATE TABLE IF NOT EXISTS raw.fx_rates" in CREATE_TABLE_SQL
    assert "PRIMARY KEY (rate_date, base_currency, quote_currency, source)" in CREATE_TABLE_SQL
    assert "ON CONFLICT (rate_date, base_currency, quote_currency, source)" in UPSERT_FX_RATE_SQL
    assert "DO UPDATE SET" in UPSERT_FX_RATE_SQL


def test_fixture_ingest_is_idempotent() -> None:
    settings = Settings(ingest_source="fixture")
    repo = FakeFxRepository()

    first_count = run_ingest(settings=settings, repo=repo)
    assert repo.schema_ensured is True
    assert first_count == 320
    assert len(repo.rows) == 320

    # Running a second time with identical input must keep the exact same row count.
    second_count = run_ingest(settings=settings, repo=repo)
    assert second_count == 320
    assert len(repo.rows) == 320


def test_upsert_updates_rate_on_conflict_without_duplicating() -> None:
    repo = FakeFxRepository()
    r1 = FxRateRecord(
        rate_date=date(2026, 2, 2),
        base_currency="USD",
        rate=Decimal("34.100000"),
        source="frankfurter",
    )
    r2 = FxRateRecord(
        rate_date=date(2026, 2, 2),
        base_currency="USD",
        rate=Decimal("34.250000"),
        source="frankfurter",
    )
    repo.upsert_rates([r1])
    repo.upsert_rates([r2])

    assert len(repo.rows) == 1
    assert repo.rows[(date(2026, 2, 2), "USD", "THB", "frankfurter")].rate == Decimal("34.250000")


def test_incremental_date_window_empty_table_falls_back_to_fx_start_date() -> None:
    repo = FakeFxRepository()
    start, end = resolve_date_window(
        ingest_source="frankfurter",
        db_source_name="frankfurter",
        start_date=None,
        end_date=None,
        fx_start_date=date(2023, 1, 1),
        repo=repo,
        today_fn=lambda: date(2026, 3, 15),
    )
    assert start == date(2023, 1, 1)
    assert end == date(2026, 3, 15)


def test_incremental_date_window_starts_at_max_plus_one_day() -> None:
    existing = FxRateRecord(
        rate_date=date(2026, 3, 10),
        base_currency="USD",
        rate=Decimal("34.500000"),
        source="frankfurter",
    )
    repo = FakeFxRepository(initial=[existing])
    start, end = resolve_date_window(
        ingest_source="frankfurter",
        db_source_name="frankfurter",
        start_date=None,
        end_date=None,
        fx_start_date=date(2023, 1, 1),
        repo=repo,
        today_fn=lambda: date(2026, 3, 15),
    )
    assert start == date(2026, 3, 11)
    assert end == date(2026, 3, 15)


def test_incremental_skips_fetch_when_already_up_to_date() -> None:
    existing = FxRateRecord(
        rate_date=date(2026, 3, 15),
        base_currency="USD",
        rate=Decimal("34.500000"),
        source="frankfurter",
    )
    repo = FakeFxRepository(initial=[existing])
    fake_source = FakeSource(records=[])
    settings = Settings(ingest_source="frankfurter")

    count = run_ingest(
        settings=settings,
        repo=repo,
        source=fake_source,
        today_fn=lambda: date(2026, 3, 15),
    )
    assert count == 0
    assert fake_source.calls == []


def test_run_ingest_rejects_inverted_date_range() -> None:
    settings = Settings(ingest_source="fixture")
    repo = FakeFxRepository()
    with pytest.raises(ValueError, match="must not be after"):
        run_ingest(start_date="2026-03-10", end_date="2026-03-01", settings=settings, repo=repo)


def test_cli_returns_nonzero_on_error(monkeypatch: pytest.MonkeyPatch) -> None:
    def _boom(*args: object, **kwargs: object) -> int:
        raise RuntimeError("db unavailable")

    monkeypatch.setattr("ingest.run.run_ingest", _boom)
    assert main(["--start", "2026-01-01", "--end", "2026-01-02"]) == 1


def test_cli_returns_zero_on_success(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("ingest.run.run_ingest", lambda **kwargs: 10)
    assert main(["--start", "2026-01-01", "--end", "2026-01-02"]) == 0
