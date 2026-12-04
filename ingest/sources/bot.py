"""Bank of Thailand (BOT) API v2 source adapter.

Portal documentation: https://portal.api.bot.or.th
Endpoint:
    GET https://gateway.api.bot.or.th/Stat-ExchangeRate/v2/DAILY_AVG_EXG_RATE/
Query params:
    start_period=YYYY-MM-DD, end_period=YYYY-MM-DD, currency=USD
Headers:
    Authorization: <BOT_API_TOKEN>
    Accept: application/json

Response JSON:
    {
      "result": {
        "data": {
          "data_detail": [
            {
              "period": "2026-11-25",
              "currency_id": "USD",
              "currency_name_eng": "USA : DOLLAR (USD)",
              "mid_rate": "33.9925000",
              ...
            }
          ]
        }
      }
    }

Note: BOT quotes some currencies (notably JPY) per 100 units (e.g., "Japan : Yen (100 Yen)").
When 100-unit quoting is detected (via `currency_name_eng` or `unit` field), the rate is
divided by 100 so `raw.fx_rates.rate` is always THB per 1 unit of `base_currency`.
"""

from __future__ import annotations

import logging
import re
import time
from collections.abc import Callable, Iterator, Sequence
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation

import httpx

from ingest.models import FxRateRecord
from ingest.sources.base import get_with_retry

logger = logging.getLogger(__name__)

BOT_EXG_RATE_URL = "https://gateway.api.bot.or.th/Stat-ExchangeRate/v2/DAILY_AVG_EXG_RATE/"
_HUNDRED_UNIT_RE = re.compile(r"\b100\b")
_MAX_DAYS_PER_REQUEST = 31


def _date_chunks(
    start: date,
    end: date,
    max_days: int = _MAX_DAYS_PER_REQUEST,
) -> Iterator[tuple[date, date]]:
    """Yield inclusive (chunk_start, chunk_end) slices of at most `max_days` days."""
    cursor = start
    step = timedelta(days=max_days - 1)
    while cursor <= end:
        chunk_end = min(cursor + step, end)
        yield cursor, chunk_end
        cursor = chunk_end + timedelta(days=1)


class BotSource:
    """Fetches daily average FX rates from the Bank of Thailand API v2."""

    def __init__(
        self,
        api_token: str,
        *,
        base_url: str = BOT_EXG_RATE_URL,
        timeout_seconds: float = 30.0,
        max_retries: int = 3,
        backoff_seconds: float = 1.0,
        client: httpx.Client | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        if not api_token.strip():
            raise ValueError("BOT_API_TOKEN is required when INGEST_SOURCE=bot")
        self._api_token = api_token.strip()
        self._base_url = base_url
        self._timeout_seconds = timeout_seconds
        self._max_retries = max_retries
        self._backoff_seconds = backoff_seconds
        self._client = client
        self._sleep_fn = sleep_fn

    @property
    def db_source_name(self) -> str:
        return "bot"

    def fetch(
        self,
        start_date: date | None,
        end_date: date | None,
        bases: Sequence[str],
    ) -> list[FxRateRecord]:
        if start_date is None or end_date is None:
            raise ValueError("BotSource requires both start_date and end_date")
        if start_date > end_date:
            logger.info(
                "Start date %s is after end date %s; nothing to fetch",
                start_date,
                end_date,
            )
            return []

        currencies = [b.upper() for b in bases if b.upper() != "THB"]
        if not currencies:
            return []

        headers = {
            "Authorization": self._api_token,
            "Accept": "application/json",
        }

        records: list[FxRateRecord] = []
        if self._client is not None:
            records = self._fetch_all(self._client, start_date, end_date, currencies, headers)
        else:
            with httpx.Client(timeout=self._timeout_seconds) as client:
                records = self._fetch_all(client, start_date, end_date, currencies, headers)

        records.sort(key=lambda r: (r.rate_date, r.base_currency))
        logger.info("Parsed %d FX records from BOT API", len(records))
        return records

    def _fetch_all(
        self,
        client: httpx.Client,
        start_date: date,
        end_date: date,
        currencies: Sequence[str],
        headers: dict[str, str],
    ) -> list[FxRateRecord]:
        allowed = set(currencies)
        records: list[FxRateRecord] = []
        for chunk_start, chunk_end in _date_chunks(start_date, end_date):
            for currency in currencies:
                params = {
                    "start_period": chunk_start.isoformat(),
                    "end_period": chunk_end.isoformat(),
                    "currency": currency,
                }
                response = get_with_retry(
                    client,
                    self._base_url,
                    params=params,
                    headers=headers,
                    max_retries=self._max_retries,
                    backoff_seconds=self._backoff_seconds,
                    sleep_fn=self._sleep_fn,
                )
                records.extend(self._parse_payload(response.json(), allowed_bases=allowed))
        return records

    def _parse_payload(
        self,
        payload: object,
        *,
        allowed_bases: set[str],
    ) -> list[FxRateRecord]:
        if not isinstance(payload, dict):
            raise ValueError(f"Unexpected BOT API response type: {type(payload).__name__}")

        result = payload.get("result")
        data = result.get("data") if isinstance(result, dict) else None
        details = data.get("data_detail") if isinstance(data, dict) else None
        if not isinstance(details, list):
            raise ValueError("BOT API response missing result.data.data_detail list")

        records: list[FxRateRecord] = []
        for item in details:
            if not isinstance(item, dict):
                continue
            currency_id = str(item.get("currency_id", "")).strip().upper()
            if currency_id not in allowed_bases:
                continue

            raw_period = str(item.get("period", "")).strip()
            raw_mid = str(item.get("mid_rate", "")).strip()
            if not raw_period or not raw_mid:
                # BOT returns empty mid_rate strings on bank holidays/weekends.
                continue

            try:
                rate_val = Decimal(raw_mid)
            except InvalidOperation:
                logger.warning(
                    "Skipping invalid BOT mid_rate %r for %s on %s",
                    raw_mid,
                    currency_id,
                    raw_period,
                )
                continue

            if rate_val <= Decimal("0"):
                continue

            rate_val = self._normalize_unit(item, currency_id, rate_val)

            records.append(
                FxRateRecord(
                    rate_date=date.fromisoformat(raw_period),
                    base_currency=currency_id,
                    quote_currency="THB",
                    rate=rate_val,
                    source=self.db_source_name,
                )
            )

        return records

    @staticmethod
    def _normalize_unit(item: dict[str, object], currency_id: str, rate_val: Decimal) -> Decimal:
        """Convert 100-unit BOT quotes (such as JPY) to THB per 1 unit."""
        raw_unit = item.get("unit")
        if raw_unit is not None:
            try:
                unit_dec = Decimal(str(raw_unit))
                if unit_dec > Decimal("1"):
                    return rate_val / unit_dec
            except InvalidOperation:
                pass

        name_eng = str(item.get("currency_name_eng", ""))
        name_th = str(item.get("currency_name_th", ""))
        if _HUNDRED_UNIT_RE.search(name_eng) or _HUNDRED_UNIT_RE.search(name_th):
            return rate_val / Decimal("100")

        # Defensive fallback for JPY when BOT omits unit metadata: 100 JPY is ~20-35 THB.
        if currency_id == "JPY" and rate_val > Decimal("5"):
            return rate_val / Decimal("100")

        return rate_val
