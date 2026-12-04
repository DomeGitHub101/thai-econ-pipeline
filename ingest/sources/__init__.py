"""FX data source adapters."""

from ingest.sources.base import FxSource
from ingest.sources.bot import BotSource
from ingest.sources.fixture import FixtureSource
from ingest.sources.frankfurter import FrankfurterSource

__all__ = ["BotSource", "FixtureSource", "FrankfurterSource", "FxSource"]
