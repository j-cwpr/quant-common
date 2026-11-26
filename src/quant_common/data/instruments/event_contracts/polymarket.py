"""Historical and live market-data loaders for Polymarket contracts."""

import json
import threading
from collections.abc import Iterable, Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any
from urllib.error import HTTPError
from urllib.parse import quote

from quant_common.data.instruments.event_contracts._common import (
    get_json,
    parse_api_datetime,
    post_json,
    resolve_range,
    trailing_range,
)
from quant_common.data.instruments.event_contracts._weather_orderbook import (
    WeatherEvent,
    WeatherMarket,
    WeatherOrderBookSnapshot,
    build_weather_snapshot,
    dates_inclusive,
    expand_event_slug_template,
    normalize_weather_orderbook_snapshots,
    parse_price_size_levels,
    parse_weather_event_date,
)
from quant_common.data.instruments.event_contracts._weather_normalization import (
    parse_temperature_bucket,
)

GAMMA_BASE_URL = "https://gamma-api.polymarket.com"
DATA_API_BASE_URL = "https://data-api.polymarket.com/v2"
CLOB_BASE_URL = "https://clob.polymarket.com"
_MAX_EXPLICIT_RANGE = timedelta(days=15)
_MAX_BOOKS_PER_REQUEST = 500


@dataclass(frozen=True, slots=True)
class PolymarketPricePoint:
    """One historical outcome-price observation from Polymarket."""

    asset_id: str
    timestamp_utc: datetime
    mid: Decimal
    resolution_seconds: int
    event_slug: str | None = None
    market_slug: str | None = None
    market_question: str | None = None


def load_polymarket_binary_history(
    asset_id: str,
    *,
    start: datetime | None = None,
    end: datetime | None = None,
    cadence_minutes: int = 60,
    timeout: float = 20.0,
    data_api_base_url: str = DATA_API_BASE_URL,
) -> list[PolymarketPricePoint]:
    """Load history for one binary-market outcome asset (normally YES).

    If dates are omitted, this returns the trailing 24 hours. Polymarket accepts
    explicit history windows of at most 15 days, so longer ranges are split
    into API-sized requests. Returned rows preserve the API's timestamps; this
    function does not fill missing buckets.
    """
    if not asset_id:
        raise ValueError("asset_id must be a non-empty outcome identifier")
    if not 1 <= cadence_minutes <= 1440:
        raise ValueError("cadence_minutes must be between 1 and 1440")
    start_utc, end_utc = trailing_range(start, end, duration=timedelta(days=1))
    bucket_seconds = cadence_minutes * 60
    rows_by_timestamp: dict[datetime, PolymarketPricePoint] = {}

    chunk_start = start_utc
    while chunk_start < end_utc:
        chunk_end = min(chunk_start + _MAX_EXPLICIT_RANGE, end_utc)
        params: dict[str, Any] = {
            "token_id": asset_id,
            "start": int(chunk_start.timestamp()),
            "end": int(chunk_end.timestamp()),
            "bucket_seconds": bucket_seconds,
        }
        cursor: str | None = None
        seen_cursors: set[str] = set()
        while True:
            if cursor:
                params["cursor"] = cursor
            payload = get_json(
                data_api_base_url,
                "/prices-history",
                params=params,
                timeout=timeout,
            )
            for point in _history_points(payload):
                timestamp = _point_timestamp(point)
                if timestamp is None or timestamp < start_utc or timestamp >= end_utc:
                    continue
                raw_price = point.get("price")
                if raw_price is None:
                    continue
                rows_by_timestamp[timestamp] = PolymarketPricePoint(
                    asset_id=str(asset_id),
                    timestamp_utc=timestamp,
                    mid=Decimal(str(raw_price)),
                    resolution_seconds=int(point.get("resolution_seconds") or 0),
                )

            pagination = (
                payload.get("pagination", {}) if isinstance(payload, dict) else {}
            )
            next_cursor = (
                pagination.get("next_cursor") if isinstance(pagination, dict) else None
            )
            has_more = (
                pagination.get("has_more", bool(next_cursor))
                if isinstance(pagination, dict)
                else bool(next_cursor)
            )
            if not has_more or not next_cursor:
                break
            next_cursor = str(next_cursor)
            if next_cursor in seen_cursors:
                raise RuntimeError("Polymarket price-history cursor repeated")
            seen_cursors.add(next_cursor)
            cursor = next_cursor
        chunk_start = chunk_end

    return [rows_by_timestamp[key] for key in sorted(rows_by_timestamp)]


def load_polymarket_weather_history(
    event_slug: str,
    *,
    start: datetime | None = None,
    end: datetime | None = None,
    cadence_minutes: int = 60,
    timeout: float = 20.0,
    gamma_base_url: str = GAMMA_BASE_URL,
    data_api_base_url: str = DATA_API_BASE_URL,
    max_workers: int = 8,
) -> list[PolymarketPricePoint]:
    """Load every YES ladder market's historical price for a weather event."""
    if not event_slug:
        raise ValueError("event_slug must be a non-empty event slug")
    event = _fetch_event(event_slug, gamma_base_url=gamma_base_url, timeout=timeout)
    markets = event.get("markets") or []
    if not markets:
        raise ValueError(f"Polymarket event {event_slug!r} has no markets")

    ladder: list[tuple[str, dict[str, Any]]] = []
    for market in markets:
        if not isinstance(market, dict):
            continue
        asset_id = _yes_asset_id(market)
        if asset_id:
            ladder.append((asset_id, market))
    if not ladder:
        raise ValueError(f"No YES outcome asset IDs found for event {event_slug!r}")

    default_start, default_end = _event_default_range(
        event, [market for _, market in ladder]
    )
    start_utc, end_utc = resolve_range(
        start,
        end,
        default_start=default_start,
        default_end=default_end,
    )

    def fetch_one(item: tuple[str, dict[str, Any]]) -> list[PolymarketPricePoint]:
        asset_id, market = item
        history = load_polymarket_binary_history(
            asset_id,
            start=start_utc,
            end=end_utc,
            cadence_minutes=cadence_minutes,
            timeout=timeout,
            data_api_base_url=data_api_base_url,
        )
        market_slug = market.get("slug")
        question = market.get("question") or market.get("title")
        return [
            replace(
                point,
                event_slug=str(event.get("slug") or event_slug),
                market_slug=str(market_slug) if market_slug is not None else None,
                market_question=str(question) if question is not None else None,
            )
            for point in history
        ]

    with ThreadPoolExecutor(max_workers=max(1, max_workers)) as executor:
        all_rows = [
            row
            for market_rows in executor.map(fetch_one, ladder)
            for row in market_rows
        ]
    return sorted(
        all_rows,
        key=lambda row: (row.market_slug or "", row.timestamp_utc, row.asset_id),
    )


def normalize_polymarket_weather_history(
    rows: Iterable[PolymarketPricePoint], *, default_unit: str = "F"
) -> list[dict[str, Any]]:
    """Map Polymarket weather history points to flat, Parquet-friendly rows."""
    normalized: list[dict[str, Any]] = []
    for row in rows:
        raw_bucket = row.market_question
        bucket_fields = parse_temperature_bucket(
            raw_bucket,
            default_unit=default_unit,
        )
        normalized.append(
            {
                "datetime": row.timestamp_utc,
                "venue": "polymarket",
                "key": row.market_slug or row.asset_id,
                **bucket_fields,
                "temp_bucket_raw": raw_bucket,
                "bid": None,
                "ask": None,
                "mid": float(row.mid),
                "forward_filled": False,
                "quote_age_seconds": None,
                "source_resolution_seconds": row.resolution_seconds,
            }
        )
    return normalized


def discover_polymarket_weather_events(
    start_date: date,
    end_date: date,
    *,
    event_slug_templates: Iterable[str] = (),
    tag_ids: Iterable[str] = (),
    event_slug_prefixes: Iterable[str] = (),
    event_timezone: str = "America/New_York",
    timeout: float = 20.0,
    gamma_base_url: str = GAMMA_BASE_URL,
) -> list[WeatherEvent]:
    """Discover weather events over an inclusive local-date window.

    Slug templates support date, year, month, month_abbr, month_number, day,
    day_padded, and yy fields. Tag-based discovery can be narrowed by prefixes.
    """
    dates = dates_inclusive(start_date, end_date)
    templates = tuple(event_slug_templates)
    tags = tuple(str(tag) for tag in tag_ids)
    prefixes = tuple(prefix.lower() for prefix in event_slug_prefixes)
    if not templates and not tags:
        raise ValueError("Provide event_slug_templates or tag_ids for discovery")

    event_payloads: dict[str, dict[str, Any]] = {}
    for template in templates:
        for event_date in dates:
            slug = expand_event_slug_template(template, event_date)
            try:
                payload = _fetch_event(
                    slug,
                    gamma_base_url=gamma_base_url,
                    timeout=timeout,
                )
            except HTTPError as error:
                if error.code == 404:
                    continue
                raise
            found_slug = str(payload.get("slug") or slug)
            event_payloads[found_slug] = payload

    for tag_id in tags:
        cursor: str | None = None
        seen_cursors: set[str] = set()
        while True:
            params: dict[str, Any] = {
                "tag_id": tag_id,
                "closed": "false",
                "limit": 100,
            }
            if cursor:
                params["after_cursor"] = cursor
            page = get_json(
                gamma_base_url,
                "/events/keyset",
                params=params,
                timeout=timeout,
            )
            raw_events = page.get("events", []) if isinstance(page, dict) else page
            if isinstance(raw_events, list):
                for raw_event in raw_events:
                    if not isinstance(raw_event, dict):
                        continue
                    slug_value = raw_event.get("slug")
                    if not slug_value:
                        continue
                    slug = str(slug_value)
                    if prefixes and not slug.lower().startswith(prefixes):
                        continue
                    occurrence_date = parse_weather_event_date(
                        slug,
                        raw_event.get("strikeDate"),
                        raw_event.get("startDate"),
                    )
                    if (
                        occurrence_date is not None
                        and start_date <= occurrence_date <= end_date
                    ):
                        event_payloads.setdefault(slug, raw_event)
            next_cursor = (
                page.get("next_cursor") or page.get("nextCursor")
                if isinstance(page, dict)
                else None
            )
            if not next_cursor:
                break
            cursor = str(next_cursor)
            if cursor in seen_cursors:
                raise RuntimeError("Polymarket event-discovery cursor repeated")
            seen_cursors.add(cursor)

    events: list[WeatherEvent] = []
    for slug, raw_event in event_payloads.items():
        # Keyset pages can be metadata-only; event-by-slug includes all ladder markets.
        markets = raw_event.get("markets")
        if not isinstance(markets, list) or not markets:
            raw_event = _fetch_event(
                slug,
                gamma_base_url=gamma_base_url,
                timeout=timeout,
            )
        occurrence_date = parse_weather_event_date(
            slug,
            raw_event.get("strikeDate"),
            raw_event.get("startDate"),
        )
        if occurrence_date is None or not start_date <= occurrence_date <= end_date:
            continue
        event = _polymarket_event_to_weather_event(
            raw_event,
            event_slug=slug,
            event_date=occurrence_date,
            event_timezone=event_timezone,
        )
        if event.markets:
            events.append(event)
    return sorted(
        events,
        key=lambda event: (event.event_date or date.min, event.event_key),
    )


def load_polymarket_weather_orderbook_snapshot(
    event_slugs: str | Iterable[str],
    *,
    timeout: float = 20.0,
    gamma_base_url: str = GAMMA_BASE_URL,
    clob_base_url: str = CLOB_BASE_URL,
    event_timezone: str = "America/New_York",
    max_depth: int | None = None,
) -> list[WeatherOrderBookSnapshot]:
    """Fetch one point-in-time YES order book for each market in each event."""
    slugs = (event_slugs,) if isinstance(event_slugs, str) else tuple(event_slugs)
    if not slugs or any(not slug for slug in slugs):
        raise ValueError("event_slugs must contain at least one non-empty slug")
    events = [
        _polymarket_event_to_weather_event(
            _fetch_event(slug, gamma_base_url=gamma_base_url, timeout=timeout),
            event_slug=slug,
            event_date=None,
            event_timezone=event_timezone,
        )
        for slug in slugs
    ]
    markets = [market for event in events for market in event.markets]
    if not markets:
        raise ValueError("No YES outcome asset IDs found for the requested events")
    return _capture_polymarket_markets(
        markets,
        timeout=timeout,
        clob_base_url=clob_base_url,
        max_depth=max_depth,
    )


def normalize_polymarket_weather_orderbooks(
    rows: Iterable[WeatherOrderBookSnapshot],
) -> list[dict[str, Any]]:
    """Map Polymarket snapshots to the common order-book record schema."""
    return normalize_weather_orderbook_snapshots(tuple(rows))


def collect_polymarket_weather_orderbooks(
    event_slugs: str | Iterable[str],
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
    """Continuously fetch, cache, and yield snapshots for fixed event slugs."""
    from quant_common.data.instruments.event_contracts.service import (
        iter_fixed_event_orderbooks,
    )

    return iter_fixed_event_orderbooks(
        load_polymarket_weather_orderbook_snapshot,
        event_slugs,
        cadence_seconds=cadence_seconds,
        duration_seconds=duration_seconds,
        max_snapshots=max_snapshots,
        cache_dir=cache_dir,
        storage_format=storage_format,
        cache_flush_interval_seconds=cache_flush_interval_seconds,
        stop_event=stop_event,
        **loader_kwargs,
    )


def _capture_polymarket_markets(
    markets: Iterable[WeatherMarket],
    *,
    timeout: float,
    clob_base_url: str,
    max_depth: int | None,
) -> list[WeatherOrderBookSnapshot]:
    market_list = tuple(markets)
    snapshots: list[WeatherOrderBookSnapshot] = []
    for start in range(0, len(market_list), _MAX_BOOKS_PER_REQUEST):
        chunk = market_list[start : start + _MAX_BOOKS_PER_REQUEST]
        response = post_json(
            clob_base_url,
            "/books",
            [{"token_id": market.asset_id} for market in chunk],
            timeout=timeout,
        )
        books = response if isinstance(response, list) else []
        books_by_asset: dict[str, dict[str, Any]] = {}
        for book in books:
            if isinstance(book, dict):
                asset = book.get("asset_id") or book.get("assetId")
                if asset is not None:
                    books_by_asset[str(asset)] = book
        captured_at = datetime.now(UTC)
        for index, market in enumerate(chunk):
            book = books_by_asset.get(market.asset_id)
            if book is None and index < len(books) and isinstance(books[index], dict):
                book = books[index]
            book = book or {}
            snapshots.append(
                build_weather_snapshot(
                    market,
                    captured_at=captured_at,
                    bids=parse_price_size_levels(book.get("bids")),
                    asks=parse_price_size_levels(book.get("asks")),
                    book_hash=str(book["hash"]) if book.get("hash") else None,
                    source_timestamp=parse_api_datetime(book.get("timestamp")),
                    max_depth=max_depth,
                )
            )
    return snapshots


def _polymarket_event_to_weather_event(
    event: dict[str, Any],
    *,
    event_slug: str,
    event_date: date | None,
    event_timezone: str,
) -> WeatherEvent:
    actual_slug = str(event.get("slug") or event_slug)
    resolved_date = event_date or parse_weather_event_date(
        actual_slug,
        event.get("strikeDate"),
        event.get("startDate"),
    )
    markets: list[WeatherMarket] = []
    for raw_market in event.get("markets") or []:
        if not isinstance(raw_market, dict):
            continue
        asset_id = _yes_asset_id(raw_market)
        if asset_id is None:
            continue
        market_slug = raw_market.get("slug")
        question = raw_market.get("question") or raw_market.get("title")
        market_id = (
            raw_market.get("conditionId")
            or raw_market.get("condition_id")
            or raw_market.get("id")
        )
        markets.append(
            WeatherMarket(
                venue="polymarket",
                event_key=actual_slug,
                key=str(market_slug or market_id or asset_id),
                asset_id=asset_id,
                event_date=resolved_date,
                event_timezone=event_timezone,
                temp_bucket_raw=str(question) if question is not None else None,
                market_id=str(market_id) if market_id is not None else None,
                question=str(question) if question is not None else None,
                status="closed" if raw_market.get("closed") is True else "open",
            )
        )
    return WeatherEvent(
        venue="polymarket",
        event_key=actual_slug,
        event_date=resolved_date,
        event_timezone=event_timezone,
        status=(
            "closed"
            if event.get("closed") is True
            else "inactive"
            if event.get("active") is False
            else "open"
        ),
        markets=tuple(markets),
        title=str(event.get("title")) if event.get("title") is not None else None,
    )


def _fetch_event(
    event_slug: str, *, gamma_base_url: str, timeout: float
) -> dict[str, Any]:
    payload = get_json(
        gamma_base_url,
        f"/events/slug/{quote(event_slug, safe='')}",
        timeout=timeout,
    )
    if isinstance(payload, list):
        if not payload:
            raise LookupError(f"No Polymarket event found for slug {event_slug!r}")
        payload = payload[0]
    if not isinstance(payload, dict):
        raise TypeError("Unexpected Polymarket event response")
    return payload


def _history_points(payload: Any) -> Iterable[dict[str, Any]]:
    if isinstance(payload, list):
        return (point for point in payload if isinstance(point, dict))
    if isinstance(payload, dict):
        points = payload.get("data") or payload.get("history") or []
        if isinstance(points, list):
            return (point for point in points if isinstance(point, dict))
    return ()


def _point_timestamp(point: dict[str, Any]) -> datetime | None:
    value = point.get("timestamp") or point.get("t")
    return parse_api_datetime(value)


def _decode_list(value: Any) -> list[Any]:
    if isinstance(value, list):
        return value
    if isinstance(value, str):
        try:
            decoded = json.loads(value)
        except json.JSONDecodeError:
            return []
        return decoded if isinstance(decoded, list) else []
    return []


def _yes_asset_id(market: dict[str, Any]) -> str | None:
    """Extract the YES asset ID from current or legacy Gamma market metadata."""
    outcomes = market.get("outcomes")
    if isinstance(outcomes, str):
        try:
            outcomes = json.loads(outcomes)
        except json.JSONDecodeError:
            outcomes = None

    if isinstance(outcomes, dict):
        yes_outcome = next(
            (value for key, value in outcomes.items() if str(key).lower() == "yes"),
            None,
        )
        if isinstance(yes_outcome, dict):
            direct = _asset_id_from_object(yes_outcome)
            if direct:
                return direct

    position_ids = _decode_list(market.get("positionIds") or market.get("position_ids"))
    token_ids = _decode_list(market.get("clobTokenIds") or market.get("clob_token_ids"))
    asset_ids = position_ids or token_ids
    labels = _decode_list(outcomes)
    if asset_ids:
        yes_index = next(
            (
                index
                for index, label in enumerate(labels)
                if str(label).strip().lower() == "yes"
            ),
            0,
        )
        if yes_index < len(asset_ids):
            return str(asset_ids[yes_index])

    tokens = market.get("tokens")
    if isinstance(tokens, list):
        for token in tokens:
            if not isinstance(token, dict):
                continue
            label = token.get("outcome") or token.get("name") or token.get("title")
            if str(label or "").strip().lower() == "yes":
                found = _asset_id_from_object(token)
                if found:
                    return found
    return None


def _asset_id_from_object(value: dict[str, Any]) -> str | None:
    for field in (
        "positionId",
        "position_id",
        "tokenId",
        "token_id",
        "assetId",
        "asset_id",
    ):
        identifier = value.get(field)
        if identifier is not None and str(identifier):
            return str(identifier)
    return None


def _event_default_range(
    event: dict[str, Any], markets: list[dict[str, Any]]
) -> tuple[datetime, datetime]:
    now = datetime.now(UTC)
    starts = [
        parse_api_datetime(value)
        for market in markets
        for value in (
            market.get("startDate"),
            market.get("start_date"),
            market.get("createdAt"),
            market.get("created_at"),
        )
    ]
    starts.extend(
        parse_api_datetime(event.get(field))
        for field in ("startDate", "start_date", "createdAt", "created_at")
    )
    ends = [
        parse_api_datetime(value)
        for market in markets
        for value in (
            market.get("endDate"),
            market.get("end_date"),
            market.get("closedTime"),
            market.get("closed_time"),
        )
    ]
    ends.extend(
        parse_api_datetime(event.get(field))
        for field in ("endDate", "end_date", "closedTime", "closed_time")
    )
    valid_starts = [value for value in starts if value is not None]
    valid_ends = [value for value in ends if value is not None]
    default_end = min(now, max(valid_ends)) if valid_ends else now
    default_start = (
        min(valid_starts) if valid_starts else default_end - timedelta(days=1)
    )
    return default_start, default_end
