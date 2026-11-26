"""Append-only order-book snapshot cache and resumable event registry."""

from __future__ import annotations

import atexit
import gzip
import json
import os
import sqlite3
import time
import uuid
from collections import defaultdict
from contextlib import contextmanager
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Iterator
from urllib.parse import quote, unquote

from quant_common.data.config import DataConfig
from quant_common.data.instruments.event_contracts._weather_orderbook import (
    WeatherEvent,
    WeatherOrderBookSnapshot,
    weather_event_from_json,
    weather_event_to_json,
    weather_snapshot_to_record,
)


class OrderBookSnapshotCache:
    """Stage readable per-event streams and finalize one Parquet file per event."""

    def __init__(
        self,
        root: str | Path | None = None,
        *,
        storage_format: str = "parquet",
        flush_interval_seconds: float = 300.0,
    ) -> None:
        if storage_format not in {"parquet", "jsonl.gz"}:
            raise ValueError("storage_format must be 'parquet' or 'jsonl.gz'")
        if flush_interval_seconds <= 0:
            raise ValueError("flush_interval_seconds must be positive")
        if storage_format == "parquet":
            try:
                import pyarrow  # noqa: F401
            except ImportError as error:
                raise ImportError(
                    "Parquet caching requires pyarrow; install quant-common[parquet]."
                ) from error
        self.root = Path(root or DataConfig.from_env().storage_path)
        self.storage_format = storage_format
        self.flush_interval_seconds = flush_interval_seconds
        self._buffer: list[WeatherOrderBookSnapshot] = []
        self._last_flush = time.monotonic()
        self._final_paths: set[Path] = set()
        atexit.register(self.finalize)

    def append(self, snapshots: list[WeatherOrderBookSnapshot]) -> list[Path]:
        """Buffer a capture batch and flush it on the configured interval."""
        self._buffer.extend(snapshots)
        return self.flush_if_due()

    def flush_if_due(self) -> list[Path]:
        """Flush buffered rows when the configured persistence interval elapses."""
        if time.monotonic() - self._last_flush >= self.flush_interval_seconds:
            return self.flush()
        return []

    def flush(self) -> list[Path]:
        """Append buffered rows to each event's gzip stream."""
        if not self._buffer:
            self._last_flush = time.monotonic()
            return []
        pending = self._buffer
        self._buffer = []
        self._last_flush = time.monotonic()
        return self.write(pending)

    def write(self, snapshots: list[WeatherOrderBookSnapshot]) -> list[Path]:
        """Append a completed gzip member for each event in the capture batch."""
        grouped: dict[
            tuple[str, str], list[WeatherOrderBookSnapshot]
        ] = defaultdict(list)
        for snapshot in snapshots:
            grouped[(snapshot.venue, snapshot.event_key)].append(snapshot)

        paths: list[Path] = []
        for (venue, event_key), group in grouped.items():
            venue_directory = self._venue_directory(venue)
            if self.storage_format == "parquet":
                directory = (
                    self._orderbooks_root
                    / "_staging"
                    / f"venue={_partition_value(venue)}"
                )
                path = directory / f"{_event_file_stem(event_key)}.jsonl.gz"
            else:
                directory = venue_directory
                path = directory / f"{_event_file_stem(event_key)}.jsonl.gz"
                self._final_paths.add(path)
            directory.mkdir(parents=True, exist_ok=True)
            # Opening in append mode adds a gzip member. Closing it at the end
            # of each flush leaves all prior members readable.
            with gzip.open(path, "at", encoding="utf-8") as handle:
                for snapshot in group:
                    record = weather_snapshot_to_record(snapshot)
                    record["capture_date"] = snapshot.datetime.astimezone(UTC).date()
                    handle.write(
                        json.dumps(
                            record,
                            default=_json_default,
                            separators=(",", ":"),
                        )
                    )
                    handle.write("\n")
            paths.append(path)
        return paths

    def finalize(self) -> list[Path]:
        """Consolidate staged event streams into one final file per event."""
        self.flush()
        if self.storage_format == "jsonl.gz":
            return sorted(self._final_paths)

        staging_root = self._orderbooks_root / "_staging"
        staged_files = sorted(staging_root.glob("venue=*/event-*.jsonl.gz"))
        for staging_path in staged_files:
            venue = unquote(staging_path.parent.name.removeprefix("venue="))
            event_key = _event_key_from_file_stem(staging_path.name)
            final_path = self._venue_directory(venue) / (
                f"{_event_file_stem(event_key)}.parquet"
            )
            final_path.parent.mkdir(parents=True, exist_ok=True)
            self._write_event_parquet(staging_path, final_path)
            staging_path.unlink(missing_ok=True)
            self._final_paths.add(final_path)

        return sorted(self._final_paths)

    @property
    def _orderbooks_root(self) -> Path:
        return self.root / "event_contracts" / "orderbooks"

    def _venue_directory(self, venue: str) -> Path:
        return self._orderbooks_root / f"venue={_partition_value(venue)}"

    def _write_event_parquet(self, staging_path: Path, final_path: Path) -> None:
        try:
            import pyarrow as pa
            import pyarrow.parquet as pq
        except ImportError as error:
            raise ImportError(
                "Parquet caching requires pyarrow; install quant-common[parquet]."
            ) from error

        schema = _parquet_schema(pa)
        temporary_path = final_path.with_name(
            f".{final_path.name}.{uuid.uuid4().hex}.tmp"
        )
        writer = pq.ParquetWriter(temporary_path, schema, compression="zstd")
        try:
            if final_path.exists():
                existing = pq.ParquetFile(final_path)
                for batch in existing.iter_batches(batch_size=50_000):
                    records = [
                        _coerce_record_types(record)
                        for record in batch.to_pylist()
                    ]
                    writer.write_table(pa.Table.from_pylist(records, schema=schema))

            records: list[dict[str, object]] = []
            with gzip.open(staging_path, "rt", encoding="utf-8") as handle:
                for line in handle:
                    if not line.strip():
                        continue
                    records.append(_coerce_record_types(json.loads(line)))
                    if len(records) >= 50_000:
                        writer.write_table(pa.Table.from_pylist(records, schema=schema))
                        records.clear()
            if records:
                writer.write_table(pa.Table.from_pylist(records, schema=schema))
            writer.close()
            writer = None
            os.replace(temporary_path, final_path)
        except Exception:
            if writer is not None:
                writer.close()
            temporary_path.unlink(missing_ok=True)
            raise


class EventRegistry:
    """Persist discovered event metadata so a long-running run can resume."""

    def __init__(self, root: str | Path | None = None) -> None:
        root_path = Path(root or DataConfig.from_env().storage_path)
        registry_dir = root_path / "event_contracts" / "orderbooks"
        registry_dir.mkdir(parents=True, exist_ok=True)
        self.path = registry_dir / "collector_state.sqlite3"
        with self._connect() as connection:
            connection.execute(
                """CREATE TABLE IF NOT EXISTS events (
                    venue TEXT NOT NULL,
                    event_key TEXT NOT NULL,
                    event_date TEXT,
                    active INTEGER NOT NULL DEFAULT 1,
                    payload TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (venue, event_key)
                )"""
            )

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        connection = sqlite3.connect(self.path, timeout=30)
        connection.execute("PRAGMA journal_mode=WAL")
        try:
            with connection:
                yield connection
        finally:
            connection.close()

    def upsert(self, event: WeatherEvent) -> None:
        with self._connect() as connection:
            connection.execute(
                """INSERT INTO events
                    (venue, event_key, event_date, active, payload, updated_at)
                    VALUES (?, ?, ?, 1, ?, ?)
                    ON CONFLICT(venue, event_key) DO UPDATE SET
                        event_date=excluded.event_date,
                        active=1,
                        payload=excluded.payload,
                        updated_at=excluded.updated_at""",
                (
                    event.venue,
                    event.event_key,
                    event.event_date.isoformat() if event.event_date else None,
                    weather_event_to_json(event),
                    datetime.now(UTC).isoformat(),
                ),
            )

    def load_active(self) -> list[WeatherEvent]:
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT payload FROM events WHERE active=1 ORDER BY event_date, venue, event_key"
            ).fetchall()
        return [weather_event_from_json(row[0]) for row in rows]

    def mark_inactive(self, venue: str, event_key: str) -> None:
        with self._connect() as connection:
            connection.execute(
                "UPDATE events SET active=0, updated_at=? WHERE venue=? AND event_key=?",
                (datetime.now(UTC).isoformat(), venue, event_key),
            )


def _partition_value(value: str) -> str:
    return quote(value, safe="-_.") or "unknown"


def _event_file_stem(event_key: str) -> str:
    return f"event-{quote(event_key, safe='-_.')}"


def _event_key_from_file_stem(filename: str) -> str:
    suffix = ".jsonl.gz"
    if not filename.endswith(suffix) or not filename.startswith("event-"):
        raise ValueError(f"Unexpected staged event filename: {filename}")
    return unquote(filename[len("event-") : -len(suffix)])


def _coerce_record_types(record: dict[str, object]) -> dict[str, object]:
    """Convert JSON or prior Parquet values to the stable Parquet schema."""
    converted = dict(record)
    for field in ("datetime", "source_timestamp"):
        value = converted.get(field)
        if isinstance(value, str):
            text = value[:-1] + "+00:00" if value.endswith("Z") else value
            parsed = datetime.fromisoformat(text)
            converted[field] = (
                parsed.replace(tzinfo=UTC)
                if parsed.tzinfo is None
                else parsed.astimezone(UTC)
            )
    for field in ("event_date", "capture_date"):
        value = converted.get(field)
        if isinstance(value, str):
            converted[field] = date.fromisoformat(value[:10])
        elif isinstance(value, datetime):
            converted[field] = value.astimezone(UTC).date()
    if converted.get("capture_date") is None:
        captured_at = converted.get("datetime")
        if isinstance(captured_at, datetime):
            converted["capture_date"] = captured_at.astimezone(UTC).date()
    return converted


def _json_default(value: object) -> str:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    raise TypeError(f"Cannot JSON encode {type(value).__name__}")


def _parquet_schema(pa: object) -> object:
    """Use one stable nested schema even when every book in a chunk is empty."""
    level = pa.struct(
        [
            pa.field("price", pa.float64()),
            pa.field("size", pa.float64()),
        ]
    )
    return pa.schema(
        [
            pa.field("datetime", pa.timestamp("us", tz="UTC")),
            pa.field("venue", pa.string()),
            pa.field("event_key", pa.string()),
            pa.field("event_date", pa.date32()),
            pa.field("capture_date", pa.date32()),
            pa.field("event_timezone", pa.string()),
            pa.field("key", pa.string()),
            pa.field("market_id", pa.string()),
            pa.field("question", pa.string()),
            pa.field("temp_bucket_lower", pa.float64()),
            pa.field("temp_bucket_upper", pa.float64()),
            pa.field("temp_bucket_lower_inclusive", pa.bool_()),
            pa.field("temp_bucket_upper_inclusive", pa.bool_()),
            pa.field("temp_bucket_unit", pa.string()),
            pa.field("temp_bucket_parse_status", pa.string()),
            pa.field("temp_bucket_raw", pa.string()),
            pa.field("bid", pa.float64()),
            pa.field("bid_size", pa.float64()),
            pa.field("ask", pa.float64()),
            pa.field("ask_size", pa.float64()),
            pa.field("mid", pa.float64()),
            pa.field("bids", pa.list_(level)),
            pa.field("asks", pa.list_(level)),
            pa.field("book_hash", pa.string()),
            pa.field("source_timestamp", pa.timestamp("us", tz="UTC")),
        ]
    )
