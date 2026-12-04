"""CLI and callable entrypoint for FX rate ingestion.

Usage:
    python -m ingest.run [--start YYYY-MM-DD] [--end YYYY-MM-DD]
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta, timezone

from ingest.config import Settings
from ingest.db import FxRepository, PostgresFxRepository
from ingest.sources import BotSource, FixtureSource, FrankfurterSource, FxSource

BANGKOK_TZ = timezone(timedelta(hours=7))


class _JsonFormatter(logging.Formatter):
    """Minimal structured JSON log formatter."""

    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "timestamp": datetime.fromtimestamp(record.created, tz=UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, ensure_ascii=False)


def configure_logging(level: int = logging.INFO) -> None:
    """Configure structured JSON logging on stderr."""
    root = logging.getLogger()
    if not root.handlers:
        handler = logging.StreamHandler(sys.stderr)
        handler.setFormatter(_JsonFormatter())
        root.addHandler(handler)
    root.setLevel(level)


logger = logging.getLogger(__name__)


def _today_bangkok() -> date:
    return datetime.now(BANGKOK_TZ).date()


def _coerce_date(value: date | str | None) -> date | None:
    if value is None or isinstance(value, date):
        return value
    return date.fromisoformat(value.strip())


def build_source(settings: Settings) -> FxSource:
    """Instantiate the configured FX source adapter."""
    if settings.ingest_source == "frankfurter":
        return FrankfurterSource(
            timeout_seconds=settings.http_timeout_seconds,
            max_retries=settings.http_max_retries,
            backoff_seconds=settings.http_backoff_seconds,
        )
    if settings.ingest_source == "bot":
        return BotSource(
            api_token=settings.bot_api_token,
            timeout_seconds=settings.http_timeout_seconds,
            max_retries=settings.http_max_retries,
            backoff_seconds=settings.http_backoff_seconds,
        )
    if settings.ingest_source == "fixture":
        return FixtureSource()
    raise ValueError(f"Unsupported INGEST_SOURCE: {settings.ingest_source!r}")


def resolve_date_window(
    *,
    ingest_source: str,
    db_source_name: str,
    start_date: date | None,
    end_date: date | None,
    fx_start_date: date,
    repo: FxRepository,
    today_fn: Callable[[], date] = _today_bangkok,
) -> tuple[date | None, date | None]:
    """Compute effective (start_date, end_date) according to CONTRACTS.md Section 4."""
    if ingest_source == "fixture":
        # Fixture loads all rows by default, or filters when --start / --end are supplied.
        return start_date, end_date

    effective_end = end_date if end_date is not None else today_fn()
    if start_date is not None:
        effective_start = start_date
    else:
        max_existing = repo.get_max_rate_date(db_source_name)
        if max_existing is not None:
            effective_start = max_existing + timedelta(days=1)
        else:
            effective_start = fx_start_date

    return effective_start, effective_end


def run_ingest(
    start_date: date | str | None = None,
    end_date: date | str | None = None,
    *,
    settings: Settings | None = None,
    repo: FxRepository | None = None,
    source: FxSource | None = None,
    today_fn: Callable[[], date] = _today_bangkok,
) -> int:
    """Run the FX ingestion pipeline and return the number of upserted rows."""
    configure_logging()
    cfg = settings or Settings.from_env()
    parsed_start = _coerce_date(start_date)
    parsed_end = _coerce_date(end_date)

    if parsed_start is not None and parsed_end is not None and parsed_start > parsed_end:
        raise ValueError(f"start_date ({parsed_start}) must not be after end_date ({parsed_end})")

    active_source = source or build_source(cfg)
    repository = repo or PostgresFxRepository(cfg.postgres_dsn)

    repository.ensure_schema_and_table()

    eff_start, eff_end = resolve_date_window(
        ingest_source=cfg.ingest_source,
        db_source_name=active_source.db_source_name,
        start_date=parsed_start,
        end_date=parsed_end,
        fx_start_date=cfg.fx_start_date,
        repo=repository,
        today_fn=today_fn,
    )

    if eff_start is not None and eff_end is not None and eff_start > eff_end:
        logger.info(
            "FX rates for source=%s are already up to date (next=%s > end=%s)",
            active_source.db_source_name,
            eff_start,
            eff_end,
        )
        return 0

    logger.info(
        "Starting FX ingest: mode=%s db_source=%s start=%s end=%s bases=%s",
        cfg.ingest_source,
        active_source.db_source_name,
        eff_start,
        eff_end,
        ",".join(cfg.fx_bases),
    )

    records = active_source.fetch(eff_start, eff_end, cfg.fx_bases)
    upserted = repository.upsert_rates(records)
    logger.info("Completed FX ingest: upserted=%d", upserted)
    return upserted


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m ingest.run",
        description="Ingest daily FX rates against THB into raw.fx_rates.",
    )
    parser.add_argument(
        "--start",
        dest="start_date",
        default=None,
        help=(
            "Inclusive start date (YYYY-MM-DD). "
            "Defaults to incremental MAX(rate_date)+1 or FX_START_DATE."
        ),
    )
    parser.add_argument(
        "--end",
        dest="end_date",
        default=None,
        help="Inclusive end date (YYYY-MM-DD). Defaults to today (Asia/Bangkok).",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    configure_logging()
    args = _build_parser().parse_args(argv)
    try:
        run_ingest(start_date=args.start_date, end_date=args.end_date)
    except Exception:
        logger.exception("FX ingestion failed")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
