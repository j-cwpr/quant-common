"""Historical and live market-data loaders for Kalshi contracts."""

import threading
from collections.abc import Iterable, Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Literal
from urllib.error import HTTPError
from urllib.parse import quote

from quant_common.data.instruments.event_contracts._common import (
    get_json,
    parse_api_datetime,
    resolve_range,
    trailing_range,
)
from quant_common.data.instruments.event_contracts._weather_normalization import (
    parse_temperature_bucket,
)
from quant_common.data.instruments.event_contracts._weather_orderbook import (
    WeatherEvent,
    WeatherMarket,
    WeatherOrderBookSnapshot,
    build_weather_snapshot,
    normalize_weather_orderbook_snapshots,
    parse_price_size_levels,
    parse_weather_event_date,
)

KALSHI_BASE_URL = "https://external-api.kalshi.com/trade-api/v2"
_MAX_PERIODS_PER_REQUEST = 5000
_MAX_ORDERBOOKS_PER_REQUEST = 100
_OHLC_FIELDS = ("open", "high", "low", "close")


@dataclass(frozen=True, slots=True)
class KalshiCandlestick:
    """One Kalshi YES bid/ask candle, optionally client-forward-filled."""

    market_ticker: str
    timestamp_utc: datetime
    period_minutes: int
    yes_bid_open: Decimal | None
    yes_bid_high: Decimal | None
    yes_bid_low: Decimal | None
    yes_bid_close: Decimal | None
    yes_ask_open: Decimal | None
    yes_ask_high: Decimal | None
    yes_ask_low: Decimal | None
    yes_ask_close: Decimal | None
    event_ticker: str | None = None
    bucket_label: str | None = None
    bid_forward_filled: bool = False
    ask_forward_filled: bool = False
    bid_age_seconds: int | None = None
    ask_age_seconds: int | None = None


def load_kalshi_binary_history(
    market_ticker: str,
    series_ticker: str,
    *,
    start: datetime | None = None,
    end: datetime | None = None,
    cadence_minutes: Literal[1, 60, 1440] = 60,
    timeout: float = 20.0,
    api_base_url: str = KALSHI_BASE_URL,
) -> list[KalshiCandlestick]:
    """Load raw candles for one Kalshi binary market.

    If dates are omitted, this returns the trailing 24 hours. It first queries
    the live candlestick route and falls back to the historical route when the
    market has moved to Kalshi's archive. This single-market helper returns the
    API candles as supplied; event-wide quote forward-filling happens in
    ``load_kalshi_weather_history``.
    """
    if not market_ticker or not series_ticker:
        raise ValueError("market_ticker and series_ticker must be non-empty")
    if cadence_minutes not in (1, 60, 1440):
        raise ValueError("cadence_minutes must be one of 1, 60, or 1440")
    start_utc, end_utc = trailing_range(start, end, duration=timedelta(days=1))
    period_seconds = cadence_minutes * 60
    start_ts = int(start_utc.timestamp())
    end_ts = int(end_utc.timestamp())
    if start_ts >= end_ts:
        raise ValueError("start and end must differ by at least one second")

    market_path = quote(market_ticker, safe="")
    series_path = quote(series_ticker, safe="")
    rows_by_timestamp: dict[datetime, KalshiCandlestick] = {}
    chunk_start = start_ts
    while chunk_start < end_ts:
        chunk_end = min(
            end_ts,
            chunk_start + _MAX_PERIODS_PER_REQUEST * period_seconds,
        )
        params = {
            "start_ts": chunk_start,
            "end_ts": chunk_end,
            "period_interval": cadence_minutes,
        }
        candles = _get_candlestick_chunk(
            api_base_url=api_base_url,
            series_path=series_path,
            market_path=market_path,
            params=params,
            timeout=timeout,
        )
        for candle in candles:
            timestamp = parse_api_datetime(candle.get("end_period_ts"))
            if timestamp is None or timestamp < start_utc or timestamp >= end_utc:
                continue
            rows_by_timestamp[timestamp] = _parse_candle(
                market_ticker=market_ticker,
                timestamp=timestamp,
                cadence_minutes=cadence_minutes,
                candle=candle,
            )
        chunk_start = chunk_end

    return [rows_by_timestamp[key] for key in sorted(rows_by_timestamp)]


def load_kalshi_weather_history(
    event_ticker: str,
    *,
    start: datetime | None = None,
    end: datetime | None = None,
    cadence_minutes: Literal[1, 60, 1440] = 60,
    timeout: float = 20.0,
    api_base_url: str = KALSHI_BASE_URL,
    max_workers: int = 8,
) -> list[KalshiCandlestick]:
    """Load every temperature band's bid/ask candles for a Kalshi event.

    Each market is aligned independently to the requested cadence. Missing
    bars are forward-filled client-side from the last known YES bid/ask close,
    within that market's open/close times. Rows identify filled sides and the
    age of their carried quote. No quote is filled before its first observed
    value.
    """
    if not event_ticker:
        raise ValueError("event_ticker must be a non-empty event ticker")
    if cadence_minutes not in (1, 60, 1440):
        raise ValueError("cadence_minutes must be one of 1, 60, or 1440")
    payload = get_json(
        api_base_url,
        f"/events/{quote(event_ticker, safe='')}",
        timeout=timeout,
    )
    if not isinstance(payload, dict):
        raise TypeError("Unexpected Kalshi event response")
    event = payload.get("event") or payload
    if not isinstance(event, dict):
        raise TypeError("Unexpected Kalshi event metadata")
    raw_markets = payload.get("markets") or event.get("markets") or []
    markets = [market for market in raw_markets if isinstance(market, dict)]
    if not markets:
        raise ValueError(f"Kalshi event {event_ticker!r} has no markets")

    default_start, default_end = _event_default_range(markets)
    start_utc, end_utc = resolve_range(
        start,
        end,
        default_start=default_start,
        default_end=default_end,
    )
    series_ticker = event.get("series_ticker") or next(
        (
            market.get("series_ticker")
            for market in markets
            if market.get("series_ticker")
        ),
        None,
    )
    if not series_ticker:
        raise ValueError(f"No series_ticker found for event {event_ticker!r}")

    def fetch_one(market: dict[str, Any]) -> list[KalshiCandlestick]:
        ticker = market.get("ticker")
        if not ticker:
            return []
        market_start, market_end = _market_range(
            market,
            start_utc=start_utc,
            end_utc=end_utc,
        )
        if market_start >= market_end:
            return []
        raw_rows = load_kalshi_binary_history(
            str(ticker),
            str(series_ticker),
            start=market_start,
            end=market_end,
            cadence_minutes=cadence_minutes,
            timeout=timeout,
            api_base_url=api_base_url,
        )
        bucket = (
            market.get("yes_sub_title") or market.get("subtitle") or market.get("title")
        )
        annotated = [
            replace(
                row,
                event_ticker=event_ticker,
                bucket_label=str(bucket) if bucket is not None else None,
            )
            for row in raw_rows
        ]
        return _forward_fill_market(
            annotated,
            market_ticker=str(ticker),
            event_ticker=event_ticker,
            bucket_label=str(bucket) if bucket is not None else None,
            start=market_start,
            end=market_end,
            cadence_minutes=cadence_minutes,
        )

    with ThreadPoolExecutor(max_workers=max(1, max_workers)) as executor:
        all_rows = [
            row
            for market_rows in executor.map(fetch_one, markets)
            for row in market_rows
        ]
    return sorted(
        all_rows,
        key=lambda row: (row.timestamp_utc, row.market_ticker),
    )


def normalize_kalshi_weather_history(
    rows: Iterable[KalshiCandlestick], *, default_unit: str = "F"
) -> list[dict[str, Any]]:
    """Map Kalshi weather candles to flat, Parquet-friendly rows.

    The normalized bid and ask use each cadence candle's close. ``mid`` is
    populated only when both quote sides are available.
    """
    normalized: list[dict[str, Any]] = []
    for row in rows:
        raw_bucket = row.bucket_label
        bucket_fields = parse_temperature_bucket(
            raw_bucket,
            default_unit=default_unit,
        )
        bid = float(row.yes_bid_close) if row.yes_bid_close is not None else None
        ask = float(row.yes_ask_close) if row.yes_ask_close is not None else None
        ages = [
            age for age in (row.bid_age_seconds, row.ask_age_seconds) if age is not None
        ]
        normalized.append(
            {
                "datetime": row.timestamp_utc,
                "venue": "kalshi",
                "key": row.market_ticker,
                **bucket_fields,
                "temp_bucket_raw": raw_bucket,
                "bid": bid,
                "ask": ask,
                "mid": (bid + ask) / 2 if bid is not None and ask is not None else None,
                "forward_filled": row.bid_forward_filled or row.ask_forward_filled,
                "quote_age_seconds": max(ages) if ages else None,
                "source_resolution_seconds": row.period_minutes * 60,
            }
        )
    return normalized


def discover_kalshi_weather_events(
    start_date: date,
    end_date: date,
    *,
    series_tickers: Iterable[str],
    event_timezone: str = "America/New_York",
    timeout: float = 20.0,
    api_base_url: str = KALSHI_BASE_URL,
) -> list[WeatherEvent]:
    """Discover open and unopened weather events for the requested series."""
    if start_date > end_date:
        raise ValueError("start_date must be on or before end_date")
    tickers = tuple(dict.fromkeys(str(ticker) for ticker in series_tickers if ticker))
    if not tickers:
        raise ValueError("series_tickers must contain at least one series ticker")

    events_by_ticker: dict[str, WeatherEvent] = {}
    for series_ticker in tickers:
        for status in ("unopened", "open", "closed", "settled"):
            cursor: str | None = None
            seen_cursors: set[str] = set()
            while True:
                params: dict[str, Any] = {
                    "series_ticker": series_ticker,
                    "status": status,
                    "with_nested_markets": "true",
                    "limit": 200,
                }
                if cursor:
                    params["cursor"] = cursor
                payload = get_json(
                    api_base_url,
                    "/events",
                    params=params,
                    timeout=timeout,
                )
                raw_events = (
                    payload.get("events", [])
                    if isinstance(payload, dict)
                    else []
                )
                for raw_event in raw_events:
                    if not isinstance(raw_event, dict):
                        continue
                    event_ticker = str(raw_event.get("event_ticker") or "")
                    if not event_ticker:
                        continue
                    event_date = parse_weather_event_date(
                        event_ticker,
                        raw_event.get("strike_date"),
                    )
                    if event_date is None or not start_date <= event_date <= end_date:
                        continue
                    event = _kalshi_event_to_weather_event(
                        {**raw_event, "status": raw_event.get("status") or status},
                        event_ticker=event_ticker,
                        event_date=event_date,
                        event_timezone=event_timezone,
                        api_base_url=api_base_url,
                        timeout=timeout,
                    )
                    if event.markets:
                        events_by_ticker[event_ticker] = event
                next_cursor = payload.get("cursor") if isinstance(payload, dict) else None
                if not next_cursor:
                    break
                cursor = str(next_cursor)
                if cursor in seen_cursors:
                    raise RuntimeError("Kalshi event-discovery cursor repeated")
                seen_cursors.add(cursor)
    return sorted(
        events_by_ticker.values(),
        key=lambda event: (event.event_date or date.min, event.event_key),
    )


def load_kalshi_weather_orderbook_snapshot(
    event_tickers: str | Iterable[str],
    *,
    timeout: float = 20.0,
    api_base_url: str = KALSHI_BASE_URL,
    event_timezone: str = "America/New_York",
    max_depth: int | None = None,
) -> list[WeatherOrderBookSnapshot]:
    """Fetch one point-in-time YES order book for every market in each event."""
    tickers = (
        (event_tickers,)
        if isinstance(event_tickers, str)
        else tuple(event_tickers)
    )
    if not tickers or any(not ticker for ticker in tickers):
        raise ValueError("event_tickers must contain at least one non-empty ticker")
    events: list[WeatherEvent] = []
    for ticker in tickers:
        payload = get_json(
            api_base_url,
            f"/events/{quote(ticker, safe='')}",
            params={"with_nested_markets": "true"},
            timeout=timeout,
        )
        event_payload = payload.get("event") or payload if isinstance(payload, dict) else {}
        if not isinstance(event_payload, dict):
            continue
        if "markets" not in event_payload and isinstance(payload, dict):
            event_payload = {**event_payload, "markets": payload.get("markets", [])}
        event_date = parse_weather_event_date(
            ticker,
            event_payload.get("strike_date"),
        )
        events.append(
            _kalshi_event_to_weather_event(
                event_payload,
                event_ticker=ticker,
                event_date=event_date,
                event_timezone=event_timezone,
                api_base_url=api_base_url,
                timeout=timeout,
            )
        )
    markets = [market for event in events for market in event.markets]
    if not markets:
        raise ValueError("No markets found for the requested Kalshi events")
    return _capture_kalshi_markets(
        markets,
        timeout=timeout,
        api_base_url=api_base_url,
        max_depth=max_depth,
    )


def normalize_kalshi_weather_orderbooks(
    rows: Iterable[WeatherOrderBookSnapshot],
) -> list[dict[str, Any]]:
    """Map Kalshi snapshots to the common order-book record schema."""
    return normalize_weather_orderbook_snapshots(tuple(rows))


def collect_kalshi_weather_orderbooks(
    event_tickers: str | Iterable[str],
    *,
    cadence_seconds: float = 10.0,
    duration_seconds: float | None = None,
    max_snapshots: int | None = None,
    cache_dir: str | Path | None = None,
    storage_format: str = "parquet",
    cache_flush_interval_seconds: float = 300.0,
    stop_event: threading.Event | None = None,
    **loader_kwargs: Any,
) -> Iterator[list[WeatherOrderBookSnapshot]]:
    """Continuously fetch, cache, and yield snapshots for fixed event tickers."""
    from quant_common.data.instruments.event_contracts.service import (
        iter_fixed_event_orderbooks,
    )

    return iter_fixed_event_orderbooks(
        load_kalshi_weather_orderbook_snapshot,
        event_tickers,
        cadence_seconds=cadence_seconds,
        duration_seconds=duration_seconds,
        max_snapshots=max_snapshots,
        cache_dir=cache_dir,
        storage_format=storage_format,
        cache_flush_interval_seconds=cache_flush_interval_seconds,
        stop_event=stop_event,
        **loader_kwargs,
    )


def _capture_kalshi_markets(
    markets: Iterable[WeatherMarket],
    *,
    timeout: float,
    api_base_url: str,
    max_depth: int | None,
) -> list[WeatherOrderBookSnapshot]:
    market_list = tuple(markets)
    snapshots: list[WeatherOrderBookSnapshot] = []
    for start in range(0, len(market_list), _MAX_ORDERBOOKS_PER_REQUEST):
        chunk = market_list[start : start + _MAX_ORDERBOOKS_PER_REQUEST]
        payload = get_json(
            api_base_url,
            "/markets/orderbooks",
            params={"tickers": [market.asset_id for market in chunk]},
            timeout=timeout,
        )
        raw_books = payload.get("orderbooks", []) if isinstance(payload, dict) else []
        books_by_ticker = {
            str(book.get("ticker")): book
            for book in raw_books
            if isinstance(book, dict) and book.get("ticker") is not None
        }
        captured_at = datetime.now(UTC)
        for market in chunk:
            book = books_by_ticker.get(market.asset_id, {})
            fixed_point = book.get("orderbook_fp")
            orderbook = fixed_point or book.get("orderbook") or {}
            legacy_scale = 1.0 if fixed_point is not None else 100.0
            yes_bids = parse_price_size_levels(
                orderbook.get("yes_dollars") or orderbook.get("yes"),
                price_scale=1.0 if orderbook.get("yes_dollars") else legacy_scale,
            )
            no_bids = parse_price_size_levels(
                orderbook.get("no_dollars") or orderbook.get("no"),
                price_scale=1.0 if orderbook.get("no_dollars") else legacy_scale,
            )
            yes_asks = [(1.0 - price, size) for price, size in no_bids]
            snapshots.append(
                build_weather_snapshot(
                    market,
                    captured_at=captured_at,
                    bids=yes_bids,
                    asks=yes_asks,
                    max_depth=max_depth,
                )
            )
    return snapshots


def _kalshi_event_to_weather_event(
    event: dict[str, Any],
    *,
    event_ticker: str,
    event_date: date | None,
    event_timezone: str,
    api_base_url: str,
    timeout: float,
) -> WeatherEvent:
    actual_ticker = str(event.get("event_ticker") or event_ticker)
    resolved_date = event_date or parse_weather_event_date(
        actual_ticker,
        event.get("strike_date"),
    )
    raw_markets = event.get("markets")
    if not isinstance(raw_markets, list) or not raw_markets:
        detail = get_json(
            api_base_url,
            f"/events/{quote(actual_ticker, safe='')}",
            params={"with_nested_markets": "true"},
            timeout=timeout,
        )
        raw_markets = detail.get("markets", []) if isinstance(detail, dict) else []
    markets: list[WeatherMarket] = []
    for raw_market in raw_markets:
        if not isinstance(raw_market, dict):
            continue
        market_ticker = raw_market.get("ticker")
        if not market_ticker:
            continue
        bucket = (
            raw_market.get("yes_sub_title")
            or raw_market.get("subtitle")
            or raw_market.get("title")
        )
        markets.append(
            WeatherMarket(
                venue="kalshi",
                event_key=actual_ticker,
                key=str(market_ticker),
                asset_id=str(market_ticker),
                event_date=resolved_date,
                event_timezone=event_timezone,
                temp_bucket_raw=str(bucket) if bucket is not None else None,
                market_id=str(raw_market.get("market_id") or market_ticker),
                question=str(raw_market.get("title")) if raw_market.get("title") else None,
                status=str(raw_market.get("status")) if raw_market.get("status") else None,
            )
        )
    return WeatherEvent(
        venue="kalshi",
        event_key=actual_ticker,
        event_date=resolved_date,
        event_timezone=event_timezone,
        status=str(event.get("status")) if event.get("status") else None,
        markets=tuple(markets),
        title=str(event.get("title")) if event.get("title") is not None else None,
    )


def _get_candlestick_chunk(
    *,
    api_base_url: str,
    series_path: str,
    market_path: str,
    params: dict[str, int],
    timeout: float,
) -> list[dict[str, Any]]:
    live_path = f"/series/{series_path}/markets/{market_path}/candlesticks"
    historical_path = f"/historical/markets/{market_path}/candlesticks"
    live_payload: Any = None
    try:
        live_payload = get_json(
            api_base_url,
            live_path,
            params=params,
            timeout=timeout,
        )
    except HTTPError as error:
        if error.code != 404:
            raise
        historical_payload = get_json(
            api_base_url,
            historical_path,
            params=params,
            timeout=timeout,
        )
        return _candles_from_payload(historical_payload)

    live_candles = _candles_from_payload(live_payload)
    if live_candles:
        return live_candles
    # A settled market can return an empty live response during archive handoff.
    try:
        historical_payload = get_json(
            api_base_url,
            historical_path,
            params=params,
            timeout=timeout,
        )
    except HTTPError as error:
        if error.code == 404:
            return live_candles
        raise
    return _candles_from_payload(historical_payload) or live_candles


def _candles_from_payload(payload: Any) -> list[dict[str, Any]]:
    if not isinstance(payload, dict):
        return []
    candles = payload.get("candlesticks") or []
    return [candle for candle in candles if isinstance(candle, dict)]


def _parse_candle(
    *,
    market_ticker: str,
    timestamp: datetime,
    cadence_minutes: int,
    candle: dict[str, Any],
) -> KalshiCandlestick:
    bid = candle.get("yes_bid") or {}
    ask = candle.get("yes_ask") or {}
    parsed: dict[str, Decimal | None] = {}
    for side, values in (("bid", bid), ("ask", ask)):
        for field in _OHLC_FIELDS:
            raw = values.get(f"{field}_dollars", values.get(field))
            parsed[f"yes_{side}_{field}"] = _decimal_or_none(raw)
    return KalshiCandlestick(
        market_ticker=market_ticker,
        timestamp_utc=timestamp,
        period_minutes=cadence_minutes,
        **parsed,
    )


def _decimal_or_none(value: Any) -> Decimal | None:
    if value is None or value == "":
        return None
    try:
        return Decimal(str(value))
    except InvalidOperation, ValueError:
        return None


def _event_default_range(
    markets: list[dict[str, Any]],
) -> tuple[datetime, datetime]:
    now = datetime.now(UTC)
    opens = [
        parse_api_datetime(value)
        for market in markets
        for value in (
            market.get("open_time"),
            market.get("created_time"),
        )
    ]
    closes = [
        parse_api_datetime(value)
        for market in markets
        for value in (
            market.get("close_time"),
            market.get("expected_expiration_time"),
        )
    ]
    valid_opens = [value for value in opens if value is not None]
    valid_closes = [value for value in closes if value is not None]
    default_end = min(now, max(valid_closes)) if valid_closes else now
    default_start = min(valid_opens) if valid_opens else default_end - timedelta(days=1)
    return default_start, default_end


def _market_range(
    market: dict[str, Any],
    *,
    start_utc: datetime,
    end_utc: datetime,
) -> tuple[datetime, datetime]:
    open_time = parse_api_datetime(market.get("open_time"))
    close_time = parse_api_datetime(market.get("close_time"))
    market_start = max(start_utc, open_time) if open_time is not None else start_utc
    market_end = min(end_utc, close_time) if close_time is not None else end_utc
    return market_start, market_end


def _forward_fill_market(
    rows: list[KalshiCandlestick],
    *,
    market_ticker: str,
    event_ticker: str,
    bucket_label: str | None,
    start: datetime,
    end: datetime,
    cadence_minutes: int,
) -> list[KalshiCandlestick]:
    """Build a cadence grid and carry each side's last observed close forward."""
    period_seconds = cadence_minutes * 60
    start_ts = int(start.timestamp())
    end_ts = int(end.timestamp())
    first_grid_ts = ((start_ts + period_seconds - 1) // period_seconds) * period_seconds
    raw_by_ts = {int(row.timestamp_utc.timestamp()): row for row in rows}
    last_close: dict[str, Decimal | None] = {"bid": None, "ask": None}
    last_observed_ts: dict[str, int | None] = {"bid": None, "ask": None}
    output: list[KalshiCandlestick] = []

    for timestamp in range(first_grid_ts, end_ts, period_seconds):
        raw = raw_by_ts.get(timestamp)
        values: dict[str, Decimal | None] = {}
        filled: dict[str, bool] = {}
        ages: dict[str, int | None] = {}
        for side in ("bid", "ask"):
            raw_values = [
                getattr(raw, f"yes_{side}_{field}") if raw is not None else None
                for field in _OHLC_FIELDS
            ]
            has_observation = any(value is not None for value in raw_values)
            side_filled = False
            if not has_observation and last_close[side] is not None:
                side_values = [last_close[side]] * len(_OHLC_FIELDS)
                side_filled = True
            else:
                side_values = []
                for value in raw_values:
                    if value is None and last_close[side] is not None:
                        side_values.append(last_close[side])
                        side_filled = True
                    else:
                        side_values.append(value)
                raw_close = raw_values[-1]
                if raw_close is not None:
                    last_close[side] = raw_close
                    last_observed_ts[side] = timestamp

            for field, value in zip(_OHLC_FIELDS, side_values):
                values[f"yes_{side}_{field}"] = value
            filled[side] = side_filled
            observed_ts = last_observed_ts[side]
            ages[side] = timestamp - observed_ts if observed_ts is not None else None

        output.append(
            KalshiCandlestick(
                market_ticker=market_ticker,
                timestamp_utc=datetime.fromtimestamp(timestamp, UTC),
                period_minutes=cadence_minutes,
                event_ticker=event_ticker,
                bucket_label=bucket_label,
                bid_forward_filled=filled["bid"],
                ask_forward_filled=filled["ask"],
                bid_age_seconds=ages["bid"],
                ask_age_seconds=ages["ask"],
                **values,
            )
        )
    return output
