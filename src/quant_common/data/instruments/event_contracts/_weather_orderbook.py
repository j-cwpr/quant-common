"""Shared weather event order-book records and normalization helpers."""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any, Literal

from quant_common.data.instruments.event_contracts._common import parse_api_datetime
from quant_common.data.instruments.event_contracts._weather_normalization import (
    parse_temperature_bucket,
)

OrderBookSide = Literal["bid", "ask"]

_MONTH_NAMES = (
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
)
_MONTHS = {
    name.upper(): index
    for index, name in enumerate(_MONTH_NAMES, start=1)
}
_MONTHS.update({name[:3].upper(): index for index, name in enumerate(_MONTH_NAMES, 1)})
_TICKER_DATE = re.compile(r"(?<!\d)(\d{2})(JAN|FEB|MAR|APR|MAY|JUN|JUL|AUG|SEP|OCT|NOV|DEC)(\d{2})(?!\d)", re.I)
_SLUG_DATE = re.compile(
    r"(?:on-)?(january|february|march|april|may|june|july|august|september|october|november|december)-(\d{1,2})-(20\d{2})",
    re.I,
)


@dataclass(frozen=True, slots=True)
class WeatherMarket:
    """One binary YES market in a temperature ladder."""

    venue: str
    event_key: str
    key: str
    asset_id: str
    event_date: date | None
    event_timezone: str
    temp_bucket_raw: str | None
    market_id: str | None = None
    question: str | None = None
    status: str | None = None


@dataclass(frozen=True, slots=True)
class WeatherEvent:
    """Discovered event and its current set of temperature markets."""

    venue: str
    event_key: str
    event_date: date | None
    event_timezone: str
    status: str | None
    markets: tuple[WeatherMarket, ...]
    title: str | None = None


@dataclass(frozen=True, slots=True)
class OrderBookLevel:
    """One YES-side price level, with price in [0, 1] and contract size."""

    price: float
    size: float


@dataclass(frozen=True, slots=True)
class WeatherOrderBookSnapshot:
    """One normalized point-in-time order book for a temperature bucket."""

    datetime: datetime
    venue: str
    event_key: str
    key: str
    event_date: date | None
    event_timezone: str
    temp_bucket_raw: str | None
    temp_bucket_lower: float | None
    temp_bucket_upper: float | None
    temp_bucket_lower_inclusive: bool | None
    temp_bucket_upper_inclusive: bool | None
    temp_bucket_unit: str
    temp_bucket_parse_status: str
    bid: float | None
    bid_size: float | None
    ask: float | None
    ask_size: float | None
    mid: float | None
    bids: tuple[OrderBookLevel, ...]
    asks: tuple[OrderBookLevel, ...]
    book_hash: str | None = None
    source_timestamp: datetime | None = None
    market_id: str | None = None
    question: str | None = None


def parse_weather_event_date(*values: Any) -> date | None:
    """Find the occurrence date in event metadata, a slug, or a Kalshi ticker."""
    for value in values:
        if value is None:
            continue
        if isinstance(value, datetime):
            return value.date()
        if isinstance(value, date):
            return value
        text = str(value).strip()
        if not text:
            continue
        if len(text) >= 10:
            try:
                return date.fromisoformat(text[:10])
            except ValueError:
                pass
        slug_match = _SLUG_DATE.search(text)
        if slug_match:
            month, day, year = slug_match.groups()
            try:
                return date(int(year), _MONTHS[month.upper()], int(day))
            except ValueError:
                continue
        ticker_match = _TICKER_DATE.search(text)
        if ticker_match:
            year, month, day = ticker_match.groups()
            try:
                return date(2000 + int(year), _MONTHS[month.upper()], int(day))
            except ValueError:
                continue
        parsed = parse_api_datetime(text)
        if parsed is not None:
            return parsed.date()
    return None


def dates_inclusive(start: date, end: date) -> tuple[date, ...]:
    if start > end:
        raise ValueError("start_date must be on or before end_date")
    return tuple(start + timedelta(days=offset) for offset in range((end - start).days + 1))


def expand_event_slug_template(template: str, event_date: date) -> str:
    """Expand a slug template with common date fields."""
    return template.format(
        date=event_date.isoformat(),
        year=event_date.year,
        month=event_date.strftime("%B").lower(),
        month_abbr=event_date.strftime("%b").lower(),
        month_number=f"{event_date.month:02d}",
        day=event_date.day,
        day_padded=f"{event_date.day:02d}",
        yy=f"{event_date.year % 100:02d}",
    )


def build_weather_snapshot(
    market: WeatherMarket,
    *,
    captured_at: datetime,
    bids: list[tuple[float, float]],
    asks: list[tuple[float, float]],
    book_hash: str | None = None,
    source_timestamp: datetime | None = None,
    max_depth: int | None = None,
    default_unit: str = "F",
) -> WeatherOrderBookSnapshot:
    """Sort, trim, hash, and annotate a YES-side book."""
    if captured_at.tzinfo is None or captured_at.utcoffset() is None:
        raise ValueError("captured_at must be timezone-aware")
    if max_depth is not None and max_depth < 1:
        raise ValueError("max_depth must be at least 1 or None")

    sorted_bids = tuple(
        OrderBookLevel(price=price, size=size)
        for price, size in sorted(bids, key=lambda level: level[0], reverse=True)
        if size > 0
    )
    sorted_asks = tuple(
        OrderBookLevel(price=price, size=size)
        for price, size in sorted(asks, key=lambda level: level[0])
        if size > 0
    )
    if max_depth is not None:
        sorted_bids = sorted_bids[:max_depth]
        sorted_asks = sorted_asks[:max_depth]

    if book_hash is None:
        encoded = json.dumps(
            {
                "bids": [[level.price, level.size] for level in sorted_bids],
                "asks": [[level.price, level.size] for level in sorted_asks],
            },
            separators=(",", ":"),
            sort_keys=True,
        ).encode("utf-8")
        book_hash = hashlib.sha256(encoded).hexdigest()

    bucket = parse_temperature_bucket(
        market.temp_bucket_raw,
        default_unit=default_unit,
    )
    best_bid = sorted_bids[0] if sorted_bids else None
    best_ask = sorted_asks[0] if sorted_asks else None
    return WeatherOrderBookSnapshot(
        datetime=captured_at.astimezone(UTC),
        venue=market.venue,
        event_key=market.event_key,
        key=market.key,
        event_date=market.event_date,
        event_timezone=market.event_timezone,
        temp_bucket_raw=market.temp_bucket_raw,
        temp_bucket_lower=bucket["temp_bucket_lower"],
        temp_bucket_upper=bucket["temp_bucket_upper"],
        temp_bucket_lower_inclusive=bucket["temp_bucket_lower_inclusive"],
        temp_bucket_upper_inclusive=bucket["temp_bucket_upper_inclusive"],
        temp_bucket_unit=bucket["temp_bucket_unit"],
        temp_bucket_parse_status=bucket["temp_bucket_parse_status"],
        bid=best_bid.price if best_bid else None,
        bid_size=best_bid.size if best_bid else None,
        ask=best_ask.price if best_ask else None,
        ask_size=best_ask.size if best_ask else None,
        mid=(best_bid.price + best_ask.price) / 2 if best_bid and best_ask else None,
        bids=sorted_bids,
        asks=sorted_asks,
        book_hash=book_hash,
        source_timestamp=source_timestamp,
        market_id=market.market_id,
        question=market.question,
    )


def parse_price_size_levels(
    raw_levels: Any,
    *,
    price_key: str = "price",
    size_key: str = "size",
    price_scale: float = 1.0,
) -> list[tuple[float, float]]:
    """Read either provider's [price, size] pairs or price/size objects."""
    if price_scale <= 0:
        raise ValueError("price_scale must be positive")
    if not isinstance(raw_levels, list):
        return []
    parsed: list[tuple[float, float]] = []
    for level in raw_levels:
        if isinstance(level, dict):
            price_value = level.get(price_key)
            size_value = level.get(size_key)
        elif isinstance(level, (list, tuple)) and len(level) >= 2:
            price_value, size_value = level[0], level[1]
        else:
            continue
        try:
            price = float(Decimal(str(price_value))) / price_scale
            size = float(Decimal(str(size_value)))
        except (InvalidOperation, TypeError, ValueError):
            continue
        if 0 <= price <= 1 and size > 0:
            parsed.append((price, size))
    return parsed


def weather_snapshot_to_record(snapshot: WeatherOrderBookSnapshot) -> dict[str, Any]:
    """Return the common flat schema plus nested depth levels."""
    return {
        "datetime": snapshot.datetime,
        "venue": snapshot.venue,
        "event_key": snapshot.event_key,
        "event_date": snapshot.event_date,
        "event_timezone": snapshot.event_timezone,
        "key": snapshot.key,
        "market_id": snapshot.market_id,
        "question": snapshot.question,
        "temp_bucket_lower": snapshot.temp_bucket_lower,
        "temp_bucket_upper": snapshot.temp_bucket_upper,
        "temp_bucket_lower_inclusive": snapshot.temp_bucket_lower_inclusive,
        "temp_bucket_upper_inclusive": snapshot.temp_bucket_upper_inclusive,
        "temp_bucket_unit": snapshot.temp_bucket_unit,
        "temp_bucket_parse_status": snapshot.temp_bucket_parse_status,
        "temp_bucket_raw": snapshot.temp_bucket_raw,
        "bid": snapshot.bid,
        "bid_size": snapshot.bid_size,
        "ask": snapshot.ask,
        "ask_size": snapshot.ask_size,
        "mid": snapshot.mid,
        "bids": [{"price": level.price, "size": level.size} for level in snapshot.bids],
        "asks": [{"price": level.price, "size": level.size} for level in snapshot.asks],
        "book_hash": snapshot.book_hash,
        "source_timestamp": snapshot.source_timestamp,
    }


def normalize_weather_orderbook_snapshots(
    snapshots: list[WeatherOrderBookSnapshot] | tuple[WeatherOrderBookSnapshot, ...],
) -> list[dict[str, Any]]:
    """Normalize snapshots to dictionaries with a stable cross-venue schema."""
    return [weather_snapshot_to_record(snapshot) for snapshot in snapshots]


def weather_event_to_json(event: WeatherEvent) -> str:
    def encode(value: Any) -> Any:
        if isinstance(value, (date, datetime)):
            return value.isoformat()
        raise TypeError(f"Cannot serialize {type(value).__name__}")

    payload = {
        "venue": event.venue,
        "event_key": event.event_key,
        "event_date": event.event_date,
        "event_timezone": event.event_timezone,
        "status": event.status,
        "title": event.title,
        "markets": [
            {
                "venue": market.venue,
                "event_key": market.event_key,
                "key": market.key,
                "asset_id": market.asset_id,
                "event_date": market.event_date,
                "event_timezone": market.event_timezone,
                "temp_bucket_raw": market.temp_bucket_raw,
                "market_id": market.market_id,
                "question": market.question,
                "status": market.status,
            }
            for market in event.markets
        ],
    }
    return json.dumps(payload, default=encode, separators=(",", ":"))


def weather_event_from_json(payload: str) -> WeatherEvent:
    raw = json.loads(payload)
    event_date = date.fromisoformat(raw["event_date"]) if raw.get("event_date") else None
    markets = tuple(
        WeatherMarket(
            venue=market["venue"],
            event_key=market["event_key"],
            key=market["key"],
            asset_id=market["asset_id"],
            event_date=date.fromisoformat(market["event_date"])
            if market.get("event_date")
            else event_date,
            event_timezone=market.get("event_timezone") or raw["event_timezone"],
            temp_bucket_raw=market.get("temp_bucket_raw"),
            market_id=market.get("market_id"),
            question=market.get("question"),
            status=market.get("status"),
        )
        for market in raw.get("markets", [])
    )
    return WeatherEvent(
        venue=raw["venue"],
        event_key=raw["event_key"],
        event_date=event_date,
        event_timezone=raw["event_timezone"],
        status=raw.get("status"),
        markets=markets,
        title=raw.get("title"),
    )
