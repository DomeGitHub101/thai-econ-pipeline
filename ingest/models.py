"""Pydantic data models for validated FX rate records."""

from __future__ import annotations

from datetime import date
from decimal import ROUND_HALF_UP, Decimal
from typing import Literal

from pydantic import BaseModel, Field, field_validator

RATE_QUANT = Decimal("0.000001")
QuoteCurrency = Literal["THB"]


class FxRateRecord(BaseModel):
    """A single daily FX rate row matching `raw.fx_rates` in CONTRACTS.md.

    `rate` represents THB per 1 unit of `base_currency`
    (e.g. USD -> THB ~ 34.500000, JPY -> THB ~ 0.230000).
    """

    rate_date: date
    base_currency: str = Field(min_length=3, max_length=3)
    quote_currency: QuoteCurrency = "THB"
    rate: Decimal = Field(gt=Decimal("0"))
    source: str = Field(min_length=1)

    @field_validator("base_currency")
    @classmethod
    def _normalize_base_currency(cls, value: str) -> str:
        norm = value.strip().upper()
        if len(norm) != 3 or not norm.isalpha():
            raise ValueError(f"base_currency must be a 3-letter ISO code, got {value!r}")
        if norm == "THB":
            raise ValueError("base_currency must not equal quote_currency ('THB')")
        return norm

    @field_validator("rate")
    @classmethod
    def _quantize_rate(cls, value: Decimal) -> Decimal:
        quantized = value.quantize(RATE_QUANT, rounding=ROUND_HALF_UP)
        if quantized <= Decimal("0"):
            raise ValueError(f"rate must be positive after rounding, got {value!r}")
        return quantized

    @field_validator("source")
    @classmethod
    def _normalize_source(cls, value: str) -> str:
        norm = value.strip().lower()
        if not norm:
            raise ValueError("source must be non-empty")
        return norm
