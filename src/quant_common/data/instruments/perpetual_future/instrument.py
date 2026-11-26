"""Perpetual futures instrument model."""

from dataclasses import dataclass, field
from typing import ClassVar

from quant_common.data.instruments.base import Instrument


@dataclass(frozen=True, slots=True)
class PerpetualFuture(Instrument):
    """A futures contract without expiry."""

    contract_size: float | None = None
    settlement_asset: str | None = None
    # Tardis provides these normalized CSV datasets for Hyperliquid on the
    # first day of each month. Other exchanges/providers can override them.
    data_types: tuple[str, ...] = field(
        default=("trades", "incremental_book_L2", "derivative_ticker")
    )
    historical_end_of_day_only: bool = False
    instrument_type: ClassVar[str] = "perpetual_future"
