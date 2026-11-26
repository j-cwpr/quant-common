"""Discovery supervisor for continuous weather order-book capture."""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from quant_common.data.config import DataConfig
from quant_common.data.instruments.event_contracts._orderbook_cache import (
    EventRegistry,
    OrderBookSnapshotCache,
)
from quant_common.data.instruments.event_contracts._weather_orderbook import (
    WeatherEvent,
    WeatherOrderBookSnapshot,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class WeatherOrderBookServiceConfig:
    """Configuration for a rolling, multi-event collection run."""

    polymarket_event_slug_templates: tuple[str, ...] = ()
    polymarket_tag_ids: tuple[str, ...] = ()
    polymarket_event_slug_prefixes: tuple[str, ...] = ()
    kalshi_series_tickers: tuple[str, ...] = ()
    lookahead_days: int = 7
    discovery_interval_seconds: float = 300.0
    cadence_seconds: float = 10.0
    cache_flush_interval_seconds: float = 300.0
    run_duration_seconds: float | None = None
    event_timezone: str = "America/New_York"
    cache_dir: str | Path | None = None
    storage_format: str = "parquet"
    max_depth: int | None = None
    timeout: float = 20.0
    polymarket_gamma_base_url: str = "https://gamma-api.polymarket.com"
    polymarket_clob_base_url: str = "https://clob.polymarket.com"
    kalshi_api_base_url: str = "https://external-api.kalshi.com/trade-api/v2"

    def __post_init__(self) -> None:
        if self.lookahead_days < 1:
            raise ValueError("lookahead_days must be at least 1")
        if (
            self.discovery_interval_seconds <= 0
            or self.cadence_seconds <= 0
            or self.cache_flush_interval_seconds <= 0
        ):
            raise ValueError(
                "discovery, capture, and cache flush intervals must be positive"
            )
        if self.run_duration_seconds is not None and self.run_duration_seconds <= 0:
            raise ValueError("run_duration_seconds must be positive or None")
        if self.max_depth is not None and self.max_depth < 1:
            raise ValueError("max_depth must be at least 1 or None")
        ZoneInfo(self.event_timezone)
        if self.storage_format not in {"parquet", "jsonl.gz"}:
            raise ValueError("storage_format must be 'parquet' or 'jsonl.gz'")
        if not (
            self.polymarket_event_slug_templates
            or self.polymarket_tag_ids
            or self.kalshi_series_tickers
        ):
            raise ValueError("Configure at least one Polymarket or Kalshi discovery target")


@dataclass(frozen=True, slots=True)
class WeatherOrderBookRunSummary:
    """Small summary returned when a service run stops."""

    started_at: datetime
    stopped_at: datetime
    cycles: int
    discovered_events: int
    active_events: int
    snapshots_written: int
    cache_files: tuple[str, ...]
    errors: tuple[str, ...]


def run_weather_orderbook_service(
    config: WeatherOrderBookServiceConfig,
    *,
    max_cycles: int | None = None,
    stop_event: threading.Event | None = None,
    on_snapshots: Callable[[list[WeatherOrderBookSnapshot]], None] | None = None,
) -> WeatherOrderBookRunSummary:
    """Discover upcoming events and capture all their books until stopped.

    The service batches every active market by venue. Discovery runs on its own
    interval, allowing newly listed dates and ladder markets to join a run
    without starting a polling loop per event.
    """
    if max_cycles is not None and max_cycles < 1:
        raise ValueError("max_cycles must be at least 1 or None")
    stop_event = stop_event or threading.Event()
    started_at = datetime.now(UTC)
    start_monotonic = time.monotonic()
    root = Path(config.cache_dir or DataConfig.from_env().storage_path)
    cache = OrderBookSnapshotCache(
        root,
        storage_format=config.storage_format,
        flush_interval_seconds=config.cache_flush_interval_seconds,
    )
    registry = EventRegistry(root)
    active: dict[tuple[str, str], WeatherEvent] = {}
    errors: list[str] = []
    cache_files: list[str] = []
    discovered_count = 0
    snapshot_count = 0
    cycles = 0

    today = datetime.now(ZoneInfo(config.event_timezone)).date()
    for event in registry.load_active():
        if event.event_date is not None and event.event_date < today:
            registry.mark_inactive(event.venue, event.event_key)
            continue
        if not _event_matches_config(event, config):
            continue
        active[(event.venue, event.event_key)] = event

    next_discovery = 0.0
    next_capture = 0.0
    while not stop_event.is_set():
        now_monotonic = time.monotonic()
        if (
            config.run_duration_seconds is not None
            and now_monotonic - start_monotonic >= config.run_duration_seconds
        ):
            break

        if now_monotonic >= next_discovery:
            discovery_start = datetime.now(ZoneInfo(config.event_timezone)).date()
            discovery_end = discovery_start + timedelta(days=config.lookahead_days - 1)
            discovered: list[WeatherEvent] = []
            if config.polymarket_event_slug_templates or config.polymarket_tag_ids:
                try:
                    from quant_common.data.instruments.event_contracts.polymarket import (
                        discover_polymarket_weather_events,
                    )

                    discovered.extend(
                        discover_polymarket_weather_events(
                            discovery_start,
                            discovery_end,
                            event_slug_templates=config.polymarket_event_slug_templates,
                            tag_ids=config.polymarket_tag_ids,
                            event_slug_prefixes=config.polymarket_event_slug_prefixes,
                            event_timezone=config.event_timezone,
                            timeout=config.timeout,
                            gamma_base_url=config.polymarket_gamma_base_url,
                        )
                    )
                except Exception as error:
                    message = f"Polymarket discovery failed: {type(error).__name__}: {error}"
                    logger.exception(message)
                    errors.append(message)
            if config.kalshi_series_tickers:
                try:
                    from quant_common.data.instruments.event_contracts.kalshi import (
                        discover_kalshi_weather_events,
                    )

                    discovered.extend(
                        discover_kalshi_weather_events(
                            discovery_start,
                            discovery_end,
                            series_tickers=config.kalshi_series_tickers,
                            event_timezone=config.event_timezone,
                            timeout=config.timeout,
                            api_base_url=config.kalshi_api_base_url,
                        )
                    )
                except Exception as error:
                    message = f"Kalshi discovery failed: {type(error).__name__}: {error}"
                    logger.exception(message)
                    errors.append(message)
            for event in discovered:
                identity = (event.venue, event.event_key)
                if _is_terminal_event(event):
                    registry.upsert(event)
                    registry.mark_inactive(*identity)
                    active.pop(identity, None)
                    continue
                if identity not in active:
                    discovered_count += 1
                registry.upsert(event)
                active[identity] = event
            today = datetime.now(ZoneInfo(config.event_timezone)).date()
            for identity, event in tuple(active.items()):
                if event.event_date is not None and event.event_date < today:
                    active.pop(identity, None)
                    registry.mark_inactive(*identity)
            logger.info(
                "Discovery cycle: found=%s active=%s dates=%s..%s",
                len(discovered),
                len(active),
                discovery_start,
                discovery_end,
            )
            next_discovery = time.monotonic() + config.discovery_interval_seconds

        if time.monotonic() >= next_capture:
            capture_started = time.monotonic()
            snapshots: list[WeatherOrderBookSnapshot] = []
            polymarket_markets = [
                market
                for event in active.values()
                if event.venue == "polymarket"
                for market in event.markets
            ]
            kalshi_markets = [
                market
                for event in active.values()
                if event.venue == "kalshi"
                for market in event.markets
            ]
            try:
                if polymarket_markets:
                    from quant_common.data.instruments.event_contracts.polymarket import (
                        _capture_polymarket_markets,
                    )

                    snapshots.extend(
                        _capture_polymarket_markets(
                            polymarket_markets,
                            timeout=config.timeout,
                            clob_base_url=config.polymarket_clob_base_url,
                            max_depth=config.max_depth,
                        )
                    )
            except Exception as error:
                message = f"Polymarket capture failed: {type(error).__name__}: {error}"
                logger.exception(message)
                errors.append(message)
            try:
                if kalshi_markets:
                    from quant_common.data.instruments.event_contracts.kalshi import (
                        _capture_kalshi_markets,
                    )

                    snapshots.extend(
                        _capture_kalshi_markets(
                            kalshi_markets,
                            timeout=config.timeout,
                            api_base_url=config.kalshi_api_base_url,
                            max_depth=config.max_depth,
                        )
                    )
            except Exception as error:
                message = f"Kalshi capture failed: {type(error).__name__}: {error}"
                logger.exception(message)
                errors.append(message)
            if snapshots:
                cache.append(snapshots)
                snapshot_count += len(snapshots)
                if on_snapshots is not None:
                    on_snapshots(snapshots)
            cycles += 1
            if max_cycles is not None and cycles >= max_cycles:
                break
            next_capture = _next_deadline(
                capture_started,
                config.cadence_seconds,
            )

        if config.run_duration_seconds is not None:
            remaining = config.run_duration_seconds - (time.monotonic() - start_monotonic)
            if remaining <= 0:
                break
        else:
            remaining = config.cadence_seconds
        cache.flush_if_due()
        next_wakeup = min(next_discovery, next_capture)
        wait_seconds = max(0.0, min(remaining, next_wakeup - time.monotonic()))
        stop_event.wait(wait_seconds)

    cache_files.extend(str(path) for path in cache.finalize())
    return WeatherOrderBookRunSummary(
        started_at=started_at,
        stopped_at=datetime.now(UTC),
        cycles=cycles,
        discovered_events=discovered_count,
        active_events=len(active),
        snapshots_written=snapshot_count,
        cache_files=tuple(cache_files),
        errors=tuple(errors),
    )


def iter_fixed_event_orderbooks(
    snapshot_loader: Callable[..., list[WeatherOrderBookSnapshot]],
    event_ids: str | Iterable[str],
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
    """Yield and cache repeated snapshots for a fixed set of events."""
    if cadence_seconds <= 0:
        raise ValueError("cadence_seconds must be positive")
    if duration_seconds is not None and duration_seconds <= 0:
        raise ValueError("duration_seconds must be positive or None")
    if max_snapshots is not None and max_snapshots < 1:
        raise ValueError("max_snapshots must be at least 1 or None")
    identifiers = (event_ids,) if isinstance(event_ids, str) else tuple(event_ids)
    if not identifiers:
        raise ValueError("event_ids must contain at least one identifier")
    stop_event = stop_event or threading.Event()
    cache = OrderBookSnapshotCache(
        cache_dir,
        storage_format=storage_format,
        flush_interval_seconds=cache_flush_interval_seconds,
    )
    started = time.monotonic()
    count = 0
    next_capture = started
    try:
        while not stop_event.is_set():
            now = time.monotonic()
            if duration_seconds is not None and now - started >= duration_seconds:
                break
            if now >= next_capture:
                capture_started = time.monotonic()
                snapshots = snapshot_loader(identifiers, **loader_kwargs)
                if snapshots:
                    cache.append(snapshots)
                else:
                    cache.flush_if_due()
                count += 1
                if max_snapshots is not None and count >= max_snapshots:
                    cache.finalize()
                yield snapshots
                if max_snapshots is not None and count >= max_snapshots:
                    break
                next_capture = _next_deadline(capture_started, cadence_seconds)
            wait_seconds = min(cadence_seconds, next_capture - time.monotonic())
            if duration_seconds is not None:
                wait_seconds = min(
                    wait_seconds,
                    duration_seconds - (time.monotonic() - started),
                )
            stop_event.wait(max(0.0, wait_seconds))
    finally:
        cache.finalize()


def _event_matches_config(
    event: WeatherEvent,
    config: WeatherOrderBookServiceConfig,
) -> bool:
    if event.venue == "kalshi":
        return any(
            event.event_key.startswith(f"{ticker}-")
            for ticker in config.kalshi_series_tickers
        )
    if event.venue == "polymarket":
        if config.polymarket_event_slug_templates and event.event_date is not None:
            from quant_common.data.instruments.event_contracts._weather_orderbook import (
                expand_event_slug_template,
            )

            expected = {
                expand_event_slug_template(template, event.event_date)
                for template in config.polymarket_event_slug_templates
            }
            if event.event_key in expected:
                return True
        if config.polymarket_event_slug_prefixes and event.event_key.lower().startswith(
            tuple(prefix.lower() for prefix in config.polymarket_event_slug_prefixes)
        ):
            return True
        return bool(config.polymarket_tag_ids)
    return False


def _is_terminal_event(event: WeatherEvent) -> bool:
    return (event.status or "").lower() in {
        "closed",
        "settled",
        "resolved",
        "inactive",
    }


def _next_deadline(started: float, interval: float) -> float:
    deadline = started + interval
    now = time.monotonic()
    if deadline <= now:
        missed_intervals = int((now - deadline) // interval) + 1
        deadline += missed_intervals * interval
    return deadline
