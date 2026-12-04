"""Local fixture source adapter for deterministic, offline CI and testing.

Reads `ingest/fixtures/fx_sample.json`.
Per CONTRACTS.md Section 3, fixture rows emit `source = 'frankfurter'` so downstream
dbt source priority (`bot > frankfurter`) and tests behave identically to live data.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Sequence
from datetime import date
from decimal import Decimal
from pathlib import Path

from ingest.models import FxRateRecord

logger = logging.getLogger(__name__)

DEFAULT_FIXTURE_PATH = Path(__file__).resolve().parent.parent / "fixtures" / "fx_sample.json"


class FixtureSource:
    """Loads FX rate records from a local JSON fixture without network access."""

    def __init__(self, fixture_path: Path | None = None) -> None:
        self._fixture_path = fixture_path or DEFAULT_FIXTURE_PATH

    @property
    def db_source_name(self) -> str:
        # Per CONTRACTS.md: fixture rows use source='frankfurter'.
        return "frankfurter"

    def fetch(
        self,
        start_date: date | None,
        end_date: date | None,
        bases: Sequence[str],
    ) -> list[FxRateRecord]:
        if not self._fixture_path.is_file():
            raise FileNotFoundError(f"Fixture file not found: {self._fixture_path}")

        allowed = {b.upper() for b in bases if b.upper() != "THB"}
        raw = json.loads(self._fixture_path.read_text(encoding="utf-8"))
        if not isinstance(raw, list):
            raise ValueError(f"Fixture JSON must be a list of objects, got {type(raw).__name__}")

        records: list[FxRateRecord] = []
        for item in raw:
            if not isinstance(item, dict):
                continue
            row_date = date.fromisoformat(str(item["rate_date"]))
            base = str(item["base_currency"]).strip().upper()
            if base not in allowed:
                continue
            if start_date is not None and row_date < start_date:
                continue
            if end_date is not None and row_date > end_date:
                continue

            records.append(
                FxRateRecord(
                    rate_date=row_date,
                    base_currency=base,
                    quote_currency="THB",
                    rate=Decimal(str(item["rate"])),
                    source=self.db_source_name,
                )
            )

        records.sort(key=lambda r: (r.rate_date, r.base_currency))
        logger.info("Loaded %d FX records from fixture %s", len(records), self._fixture_path.name)
        return records
