# Market data

`MarketDataService` loads configured instruments for one shared date range. The
range is start-inclusive and end-exclusive. The service routes each configured
instrument to its loader by instrument type, then registers the resulting
dataset. Instrument-specific retrieval and special loading modes live in their
respective loaders.

## Consumer usage

Consumers specify instruments and dates. Provider setup and routing are owned by
the loader layer.

```python
from datetime import date

from quant_common.data import MarketDataService
from quant_common.data.instruments import PerpetualFuture

btc = PerpetualFuture(
    exchange="binance",
    symbol="BTCUSDT",
    data_types=("trades", "quotes"),
)
market_data = MarketDataService(
    instruments=[btc],
    start_date=date(2025, 1, 1),
    end_date=date(2025, 1, 3),  # exclusive
)
registry = market_data.load()
dataset = registry.get(btc)
```

## Instrument keys and datasets

Instrument identity is a stable key independent of requested dates and data
types. Exchange values are lowercased and symbols uppercased. For example,
`PerpetualFuture(exchange="Binance", symbol="btcusdt").key` is
`perpetual_future:binance:BTCUSDT`.

The registry stores a `MarketDataset` under that key. Inspect registered keys
with `registry.keys()`, and retrieve data with `registry.get(instrument)` or
`registry.get(instrument.key)`. `MarketDataset.files_by_data_type` maps each
requested data type to its cached daily files, and its date fields describe the
requested coverage.

## Loader-owned provider routing

Each instrument loader checks local cache files first. On a cache miss, the
perpetual futures loader resolves a provider internally. Tardis is the initial
default. To override routing by data type, set
`QUANT_PERPETUAL_FUTURE_DEFAULT_PROVIDER` or provide a JSON map in
`QUANT_PERPETUAL_FUTURE_PROVIDER_OVERRIDES`, for example:

```text
QUANT_PERPETUAL_FUTURE_PROVIDER_OVERRIDES={"trades":"tardis","quotes":"other_source"}
```

Provider implementations are registered in the loader layer with
`register_provider(name, factory)`. The loader uses the configured override for
a data type when present, otherwise its default provider, and verifies that the
selected provider supports the requested instrument and data type. Provider
credentials are read by the provider implementation; Tardis reads
`TARDIS_API_KEY` from the environment. Set `QUANT_MARKET_DATA_PATH` to change
the cache root; it defaults to `data/market`.

Tardis symbols and data types must match the exchange's dataset metadata. Tardis
provides daily gzip-compressed CSV datasets; see its
[dataset API documentation](https://docs.tardis.dev/downloadable-csv-files/api).

## Perpetual-future monthly historical samples

Set `historical_end_of_day_only=True` on a `PerpetualFuture` to mark an
instrument configured for Tardis's first-of-month historical samples. The
default data types are trades, incremental L2 book updates, and derivative
ticker data. The dedicated loader method downloads that month's first day and
uses the normal cache and registry keys:

```python
from datetime import date

from quant_common.data import DataConfig, MarketDataService
from quant_common.data.instruments import PerpetualFuture

btc = PerpetualFuture(
    exchange="hyperliquid",
    symbol="BTC",
    historical_end_of_day_only=True,
)
market_data = MarketDataService(
    instruments=[btc],
    start_date=date(2024, 12, 1),
    end_date=date(2024, 12, 2),
)
registry = market_data.load()
dataset = registry.get(btc)
```

For Jupyter, use `registry = await market_data.load_async()`. The instrument's
loader sees the historical end-of-day flag and calls its dedicated monthly
sample method; the service routes by instrument type without instrument-
specific branches.

The returned `MarketDataset.files_by_data_type` maps `trades`,
`incremental_book_L2`, and `derivative_ticker` to their cached `.csv.gz` files.
Tardis's downloadable CSV datasets are already normalized to its common
cross-exchange schemas; these are ready for downstream parsing and analysis.
The first-of-month samples are publicly downloadable without a Data API key.
See [Tardis Hyperliquid coverage](https://docs.tardis.dev/historical-data-details/hyperliquid).


In a Jupyter notebook, use `await market_data.load_async()` for provider-backed loads. The synchronous `load()` method remains available to ordinary Python scripts. Tardis provides an async dataset download API, which the async loader uses to work with the notebook's running event loop.


The Tardis provider retries an HTTP 401 without authentication only for first-of-month samples, which Tardis makes publicly available. All other dates use `TARDIS_API_KEY` when present.
