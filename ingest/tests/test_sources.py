"""Unit tests for Frankfurter, BOT, and Fixture FX sources."""

from __future__ import annotations

from datetime import date
from decimal import Decimal

import httpx
import pytest
import respx

from ingest.sources.bot import BOT_EXG_RATE_URL, BotSource
from ingest.sources.fixture import FixtureSource
from ingest.sources.frankfurter import FRANKFURTER_RATES_URL, FrankfurterSource


class TestFrankfurterSource:
    @respx.mock
    def test_parses_and_inverts_rates_to_thb(self) -> None:
        route = respx.get(FRANKFURTER_RATES_URL).mock(
            return_value=httpx.Response(
                200,
                json=[
                    {"date": "2026-01-02", "base": "THB", "quote": "USD", "rate": 0.02900},
                    {"date": "2026-01-02", "base": "THB", "quote": "JPY", "rate": 4.35000},
                    {"date": "2026-01-02", "base": "THB", "quote": "AUD", "rate": 0.04500},
                ],
            )
        )

        source = FrankfurterSource(sleep_fn=lambda _: None)
        records = source.fetch(date(2026, 1, 2), date(2026, 1, 2), ["USD", "JPY"])

        assert route.called
        request = route.calls.last.request
        assert request.url.params["base"] == "THB"
        assert request.url.params["from"] == "2026-01-02"
        assert request.url.params["to"] == "2026-01-02"
        assert request.url.params["quotes"] == "USD,JPY"

        assert len(records) == 2
        by_base = {r.base_currency: r for r in records}
        assert by_base["USD"].rate == Decimal("34.482759")
        assert by_base["USD"].quote_currency == "THB"
        assert by_base["USD"].source == "frankfurter"
        assert by_base["JPY"].rate == Decimal("0.229885")

    @respx.mock
    def test_retries_on_transient_503(self) -> None:
        sleeps: list[float] = []
        route = respx.get(FRANKFURTER_RATES_URL).mock(
            side_effect=[
                httpx.Response(503, text="Service Unavailable"),
                httpx.Response(
                    200,
                    json=[{"date": "2026-01-05", "base": "THB", "quote": "USD", "rate": 0.0289}],
                ),
            ]
        )

        source = FrankfurterSource(max_retries=3, backoff_seconds=0.5, sleep_fn=sleeps.append)
        records = source.fetch(date(2026, 1, 5), date(2026, 1, 5), ["USD"])

        assert route.call_count == 2
        assert sleeps == [0.5]
        assert len(records) == 1
        assert records[0].base_currency == "USD"

    def test_returns_empty_when_start_after_end(self) -> None:
        source = FrankfurterSource()
        assert source.fetch(date(2026, 1, 10), date(2026, 1, 5), ["USD"]) == []


class TestBotSource:
    def test_requires_api_token(self) -> None:
        with pytest.raises(ValueError, match="BOT_API_TOKEN"):
            BotSource(api_token="   ")

    @respx.mock
    def test_parses_rates_normalizes_jpy_and_skips_holidays(self) -> None:
        def _handler(request: httpx.Request) -> httpx.Response:
            assert request.headers["Authorization"] == "secret-bot-token"
            cur = request.url.params["currency"]
            if cur == "USD":
                return httpx.Response(
                    200,
                    json={
                        "result": {
                            "data": {
                                "data_detail": [
                                    {
                                        "period": "2026-01-02",
                                        "currency_id": "USD",
                                        "currency_name_eng": "USA : DOLLAR (USD)",
                                        "mid_rate": "34.1250000",
                                    },
                                    {
                                        "period": "2026-01-03",
                                        "currency_id": "USD",
                                        "currency_name_eng": "USA : DOLLAR (USD)",
                                        "mid_rate": "",
                                    },
                                ]
                            }
                        }
                    },
                )
            return httpx.Response(
                200,
                json={
                    "result": {
                        "data": {
                            "data_detail": [
                                {
                                    "period": "2026-01-02",
                                    "currency_id": "JPY",
                                    "currency_name_eng": "JAPAN : YEN (100 YEN)",
                                    "mid_rate": "22.8500000",
                                }
                            ]
                        }
                    }
                },
            )

        route = respx.get(BOT_EXG_RATE_URL).mock(side_effect=_handler)
        source = BotSource(api_token="secret-bot-token", sleep_fn=lambda _: None)
        records = source.fetch(date(2026, 1, 2), date(2026, 1, 3), ["USD", "JPY"])

        assert route.call_count == 2
        assert len(records) == 2
        by_base = {r.base_currency: r for r in records}
        assert by_base["USD"].rate == Decimal("34.125000")
        assert by_base["USD"].source == "bot"
        assert by_base["JPY"].rate == Decimal("0.228500")
        assert by_base["JPY"].source == "bot"

    @respx.mock
    def test_chunks_long_date_ranges(self) -> None:
        route = respx.get(BOT_EXG_RATE_URL).mock(
            return_value=httpx.Response(200, json={"result": {"data": {"data_detail": []}}})
        )
        source = BotSource(api_token="token", sleep_fn=lambda _: None)
        # 45 days -> 2 chunks (31 days + 14 days) for 1 currency
        source.fetch(date(2026, 1, 1), date(2026, 2, 14), ["USD"])
        assert route.call_count == 2


class TestFixtureSource:
    def test_loads_all_fixture_rows_with_frankfurter_source(self) -> None:
        source = FixtureSource()
        records = source.fetch(None, None, ["USD", "EUR", "JPY", "CNY", "GBP"])

        assert len(records) == 320  # 64 weekdays * 5 currencies
        assert {r.base_currency for r in records} == {"USD", "EUR", "JPY", "CNY", "GBP"}
        assert {r.source for r in records} == {"frankfurter"}
        assert {r.quote_currency for r in records} == {"THB"}
        assert all(Decimal("0.01") < r.rate < Decimal("1000") for r in records)

    def test_filters_by_start_and_end_date(self) -> None:
        source = FixtureSource()
        records = source.fetch(date(2026, 1, 1), date(2026, 1, 9), ["USD", "EUR"])

        assert records
        assert all(date(2026, 1, 1) <= r.rate_date <= date(2026, 1, 9) for r in records)
        assert {r.base_currency for r in records} == {"USD", "EUR"}
