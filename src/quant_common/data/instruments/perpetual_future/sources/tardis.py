"""Tardis historical CSV dataset provider."""

import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
import os
from pathlib import Path
from typing import Any
import urllib.error

from tardis_dev import download_datasets, download_datasets_async, get_exchange_details

from quant_common.data.instruments.base import Instrument
from quant_common.data.instruments.perpetual_future.instrument import PerpetualFuture
from quant_common.data.provider import MarketDataProvider


class TardisProvider(MarketDataProvider):
    """Historical dataset provider backed by Tardis."""

    name = "tardis"

    def __init__(self, api_key: str | None = None) -> None:
        self.api_key = api_key if api_key is not None else os.getenv("TARDIS_API_KEY")

    def supports(self, instrument: Instrument, data_type: str) -> bool:
        return isinstance(instrument, PerpetualFuture) and data_type in {
            "trades",
            "quotes",
            "incremental_book_L2",
            "book_snapshot_5",
            "book_snapshot_25",
            "derivative_ticker",
            "liquidations",
        }

    def list_instruments(self, exchange: str) -> list[dict[str, Any]]:
        details = get_exchange_details(exchange)
        return list(details.get("datasets", {}).get("symbols", []))

    def download_dataset(
        self,
        *,
        exchange: str,
        data_type: str,
        symbol: str,
        day: date,
        destination: Path,
    ) -> Path:
        destination.parent.mkdir(parents=True, exist_ok=True)
        options = self._download_options(exchange, data_type, symbol, day, destination)
        try:
            self._download_sync(options)
        except urllib.error.HTTPError as error:
            if not self._can_retry_sample_without_key(error, day):
                raise
            options["api_key"] = ""
            self._download_sync(options)
        if not destination.exists():
            raise FileNotFoundError(
                f"Tardis did not create expected dataset: {destination}"
            )
        return destination

    @staticmethod
    def _download_sync(options: dict[str, Any]) -> None:
        """Run Tardis's synchronous downloader safely from Jupyter as well."""
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            download_datasets(**options)
            return

        # tardis-dev's sync wrapper raises when called on a thread with an
        # active event loop. Run it in a worker thread, where it can own its
        # event loop, while keeping the public loader call synchronous.
        with ThreadPoolExecutor(max_workers=1) as executor:
            executor.submit(download_datasets, **options).result()

    async def download_dataset_async(
        self,
        *,
        exchange: str,
        data_type: str,
        symbol: str,
        day: date,
        destination: Path,
    ) -> Path:
        destination.parent.mkdir(parents=True, exist_ok=True)
        options = self._download_options(exchange, data_type, symbol, day, destination)
        try:
            await download_datasets_async(**options)
        except urllib.error.HTTPError as error:
            if not self._can_retry_sample_without_key(error, day):
                raise
            options["api_key"] = ""
            await download_datasets_async(**options)
        if not destination.exists():
            raise FileNotFoundError(
                f"Tardis did not create expected dataset: {destination}"
            )
        return destination

    def _download_options(
        self, exchange: str, data_type: str, symbol: str, day: date, destination: Path
    ) -> dict[str, Any]:
        def destination_filename(*args: Any, **kwargs: Any) -> str:
            return destination.name

        return {
            "exchange": exchange,
            "data_types": [data_type],
            "from_date": day.isoformat(),
            "to_date": (day + timedelta(days=1)).isoformat(),
            "symbols": [symbol],
            "api_key": self.api_key,
            "download_dir": str(destination.parent),
            "get_filename": destination_filename,
        }

    def _can_retry_sample_without_key(
        self, error: urllib.error.HTTPError, day: date
    ) -> bool:
        """Tardis offers first-of-month sample datasets without authentication."""
        return error.code == 401 and day.day == 1 and bool(self.api_key)
