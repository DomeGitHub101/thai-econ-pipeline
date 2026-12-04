"""Base protocol and shared HTTP retry/backoff helper for FX sources."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Sequence
from datetime import date
from typing import Protocol

import httpx

from ingest.models import FxRateRecord

logger = logging.getLogger(__name__)

RETRYABLE_STATUS_CODES = frozenset({429, 500, 502, 503, 504})


class FxSource(Protocol):
    """Interface implemented by all FX rate sources."""

    @property
    def db_source_name(self) -> str:
        """Value written to `raw.fx_rates.source`."""
        ...

    def fetch(
        self,
        start_date: date | None,
        end_date: date | None,
        bases: Sequence[str],
    ) -> list[FxRateRecord]:
        """Fetch and validate FX rate records for the requested date window and bases."""
        ...


def get_with_retry(
    client: httpx.Client,
    url: str,
    *,
    params: dict[str, str] | None = None,
    headers: dict[str, str] | None = None,
    max_retries: int = 3,
    backoff_seconds: float = 1.0,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> httpx.Response:
    """Perform an HTTP GET with exponential backoff on network errors and 429/5xx responses."""
    last_exc: Exception | None = None
    for attempt in range(1, max_retries + 1):
        try:
            response = client.get(url, params=params, headers=headers)
            if response.status_code in RETRYABLE_STATUS_CODES:
                if attempt == max_retries:
                    response.raise_for_status()
                delay = backoff_seconds * (2 ** (attempt - 1))
                logger.warning(
                    "HTTP %s from %s (attempt %d/%d); retrying in %.2fs",
                    response.status_code,
                    url,
                    attempt,
                    max_retries,
                    delay,
                )
                sleep_fn(delay)
                continue
            response.raise_for_status()
            return response
        except (httpx.TimeoutException, httpx.TransportError) as exc:
            last_exc = exc
            if attempt == max_retries:
                raise
            delay = backoff_seconds * (2 ** (attempt - 1))
            logger.warning(
                "Transport error calling %s (attempt %d/%d): %s; retrying in %.2fs",
                url,
                attempt,
                max_retries,
                exc,
                delay,
            )
            sleep_fn(delay)

    assert last_exc is not None
    raise last_exc
