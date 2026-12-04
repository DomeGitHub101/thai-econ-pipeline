"""Frankfurter API v2 source adapter (free, no API key required).

Endpoint documentation: https://frankfurter.dev
Query:
    GET https://api.frankfurter.dev/v2/rates?base=THB&from=YYYY-MM-DD&to=YYYY-MM-DD&quotes=USD,EUR,...

Response JSON is a list of objects:
    [{"date": "2026-01-02", "base": "THB", "quote": "USD", "rate": 0.02912}, ...]

Because `raw.fx_rates` stores THB per 1 unit of `base_currency` (quote_currency='THB'),
each returned `THB -> <CUR>` rate is inverted (`1 / rate`) using exact Decimal arithmetic.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Sequence
from datetime import date
from decimal import Decimal

import httpx

from ingest.models import FxRateRecord
from ingest.sources.base import get_with_retry

logger = logging.getLogger(__name__)

FRANKFURTER_RATES_URL = "https://api.frankfurter.dev/v2/rates"


class FrankfurterSource:
    """Fetches daily reference FX rates from the Frankfurter v2 API."""

    def __init__(
        self,
        *,
        base_url: str = FRANKFURTER_RATES_URL,
        timeout_seconds: float = 30.0,
        max_retries: int = 3,
        backoff_seconds: float = 1.0,
        client: httpx.Client | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self._base_url = base_url
        self._timeout_seconds = timeout_seconds
        self._max_retries = max_retries
        self._backoff_seconds = backoff_seconds
        self._client = client
        self._sleep_fn = sleep_fn

    @property
    def db_source_name(self) -> str:
        return "frankfurter"

    def fetch(
        self,
        start_date: date | None,
        end_date: date | None,
        bases: Sequence[str],
    ) -> list[FxRateRecord]:
        if start_date is None or end_date is None:
            raise ValueError("FrankfurterSource requires both start_date and end_date")
        if start_date > end_date:
            logger.info(
                "Start date %s is after end date %s; nothing to fetch",
                start_date,
                end_date,
            )
            return []

        quotes = [b.upper() for b in bases if b.upper() != "THB"]
        if not quotes:
            return []

        params = {
            "base": "THB",
            "from": start_date.isoformat(),
            "to": end_date.isoformat(),
            "quotes": ",".join(quotes),
        }

        if self._client is not None:
            response = get_with_retry(
                self._client,
                self._base_url,
                params=params,
                max_retries=self._max_retries,
                backoff_seconds=self._backoff_seconds,
                sleep_fn=self._sleep_fn,
            )
        else:
            with httpx.Client(timeout=self._timeout_seconds) as client:
                response = get_with_retry(
                    client,
                    self._base_url,
                    params=params,
                    max_retries=self._max_retries,
                    backoff_seconds=self._backoff_seconds,
                    sleep_fn=self._sleep_fn,
                )

        payload = response.json()
        return self._parse_payload(payload, allowed_bases=set(quotes))

    def _parse_payload(
        self,
        payload: object,
        *,
        allowed_bases: set[str],
    ) -> list[FxRateRecord]:
        if not isinstance(payload, list):
            raise ValueError(f"Unexpected Frankfurter v2 response type: {type(payload).__name__}")

        records: list[FxRateRecord] = []
        for item in payload:
            if not isinstance(item, dict):
                continue
            quote = str(item.get("quote", "")).strip().upper()
            if quote not in allowed_bases:
                continue
            raw_rate = item.get("rate")
            raw_date = item.get("date")
            if raw_rate is None or raw_date is None:
                continue

            thb_to_quote = Decimal(str(raw_rate))
            if thb_to_quote <= Decimal("0"):
                logger.warning(
                    "Skipping non-positive rate %s for %s on %s",
                    raw_rate,
                    quote,
                    raw_date,
                )
                continue

            # Invert THB -> quote into quote -> THB (THB per 1 unit of base_currency).
            quote_to_thb = Decimal("1") / thb_to_quote
            records.append(
                FxRateRecord(
                    rate_date=date.fromisoformat(str(raw_date)),
                    base_currency=quote,
                    quote_currency="THB",
                    rate=quote_to_thb,
                    source=self.db_source_name,
                )
            )

        records.sort(key=lambda r: (r.rate_date, r.base_currency))
        logger.info("Parsed %d FX records from Frankfurter API", len(records))
        return records
