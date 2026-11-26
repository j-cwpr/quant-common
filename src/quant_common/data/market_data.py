"""Instrument-agnostic market data orchestration and registry access."""

from collections.abc import Mapping, Sequence
from datetime import date
from pathlib import Path
from typing import Any

from quant_common.data.config import DataConfig
from quant_common.data.dataset import MarketDataset
from quant_common.data.instruments.base import Instrument
from quant_common.data.instruments.perpetual_future.loaders import (
    PerpetualFutureDataLoader,
)
from quant_common.data.registry import InstrumentRegistry


class MarketDataService:
    """Loads configured instruments for one shared start-inclusive date range."""

    def __init__(
        self,
        instruments: Sequence[Instrument],
        start_date: date,
        end_date: date,
        *,
        config: DataConfig | None = None,
        registry: InstrumentRegistry | None = None,
        loaders: Mapping[str, Any] | None = None,
    ) -> None:
        if start_date >= end_date:
            raise ValueError("start_date must be earlier than end_date (exclusive)")
        self.instruments = tuple(instruments)
        self.start_date = start_date
        self.end_date = end_date
        self.config = config or DataConfig.from_env()
        self.registry = registry or InstrumentRegistry()
        self.loaders: dict[str, Any] = {
            "perpetual_future": PerpetualFutureDataLoader(
                storage_path=self.config.storage_path,
            )
        }
        if loaders:
            self.loaders.update(loaders)

    def load(self) -> InstrumentRegistry:
        """Load all configured instruments, register datasets, and return registry."""
        for instrument in self.instruments:
            loader = self._loader_for(instrument)
            dataset = loader.load(
                instrument, start_date=self.start_date, end_date=self.end_date
            )
            self.registry.register(instrument, dataset)
        return self.registry

    async def load_async(self) -> InstrumentRegistry:
        """Async loading entry point for notebooks and active event loops."""
        for instrument in self.instruments:
            loader = self._loader_for(instrument)
            dataset = await loader.load_async(
                instrument, start_date=self.start_date, end_date=self.end_date
            )
            self.registry.register(instrument, dataset)
        return self.registry

    def _loader_for(self, instrument: Instrument) -> Any:
        try:
            return self.loaders[instrument.instrument_type]
        except KeyError as error:
            raise LookupError(
                f"No data loader registered for instrument type "
                f"{instrument.instrument_type!r}"
            ) from error

    def get(self, instrument: Instrument | str) -> MarketDataset:
        """Retrieve a loaded dataset by instrument config or stable key."""
        return self.registry.get(instrument)

    @property
    def storage_path(self) -> Path:
        return Path(self.config.storage_path)
