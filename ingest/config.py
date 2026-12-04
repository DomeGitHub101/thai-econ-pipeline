"""Configuration loading for the FX ingestion service."""

from __future__ import annotations

import os
from datetime import date
from typing import Literal

from dotenv import load_dotenv
from pydantic import BaseModel, Field, field_validator

IngestSource = Literal["frankfurter", "bot", "fixture"]


class Settings(BaseModel):
    """Runtime settings populated from environment variables."""

    postgres_host: str = Field(default="postgres")
    postgres_port: int = Field(default=5432, ge=1, le=65535)
    postgres_db: str = Field(default="econ")
    postgres_user: str = Field(default="econ_user")
    postgres_password: str = Field(default="")

    ingest_source: IngestSource = Field(default="frankfurter")
    bot_api_token: str = Field(default="")
    fx_bases: list[str] = Field(default_factory=lambda: ["USD", "EUR", "JPY", "CNY", "GBP"])
    fx_start_date: date = Field(default=date(2023, 1, 1))

    http_timeout_seconds: float = Field(default=30.0, gt=0)
    http_max_retries: int = Field(default=3, ge=1, le=10)
    http_backoff_seconds: float = Field(default=1.0, gt=0)

    @field_validator("fx_bases")
    @classmethod
    def _validate_bases(cls, value: list[str]) -> list[str]:
        cleaned: list[str] = []
        for code in value:
            norm = code.strip().upper()
            if not norm:
                continue
            if len(norm) != 3 or not norm.isalpha():
                raise ValueError(f"Invalid ISO currency code in FX_BASES: {code!r}")
            if norm not in cleaned:
                cleaned.append(norm)
        if not cleaned:
            raise ValueError("FX_BASES must contain at least one valid 3-letter currency code")
        return cleaned

    @property
    def postgres_dsn(self) -> str:
        """Build a psycopg key-value connection string."""
        return (
            f"host={self.postgres_host} "
            f"port={self.postgres_port} "
            f"dbname={self.postgres_db} "
            f"user={self.postgres_user} "
            f"password={self.postgres_password}"
        )

    @classmethod
    def from_env(cls, *, load_dotenv_file: bool = True) -> Settings:
        """Load settings from process environment variables (optionally reading `.env`)."""
        if load_dotenv_file:
            load_dotenv(override=False)

        raw_bases = os.getenv("FX_BASES", "USD,EUR,JPY,CNY,GBP")
        bases = [part.strip() for part in raw_bases.split(",") if part.strip()]

        raw_source = os.getenv("INGEST_SOURCE", "frankfurter").strip().lower()
        raw_start = os.getenv("FX_START_DATE", "2023-01-01").strip()

        return cls(
            postgres_host=os.getenv("POSTGRES_HOST", "postgres"),
            postgres_port=int(os.getenv("POSTGRES_PORT", "5432")),
            postgres_db=os.getenv("POSTGRES_DB", "econ"),
            postgres_user=os.getenv("POSTGRES_USER", "econ_user"),
            postgres_password=os.getenv("POSTGRES_PASSWORD", ""),
            ingest_source=raw_source,  # type: ignore[arg-type]
            bot_api_token=os.getenv("BOT_API_TOKEN", "").strip(),
            fx_bases=bases,
            fx_start_date=date.fromisoformat(raw_start),
        )
