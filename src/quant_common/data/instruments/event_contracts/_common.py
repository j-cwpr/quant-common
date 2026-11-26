"""Small shared HTTP and timestamp helpers for event-contract loaders."""

import json
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import urlencode
from urllib.request import Request, urlopen


def get_json(
    base_url: str,
    path: str,
    *,
    params: dict[str, Any] | None = None,
    timeout: float = 20.0,
) -> Any:
    """Make a public GET request and decode its JSON response."""
    url = f"{base_url.rstrip('/')}/{path.lstrip('/')}"
    query = urlencode(
        {key: value for key, value in (params or {}).items() if value is not None},
        doseq=True,
    )
    if query:
        url = f"{url}?{query}"
    request = Request(
        url,
        headers={
            "Accept": "application/json",
            "User-Agent": "quant-common-event-contract-loader/0.1",
        },
    )
    with urlopen(request, timeout=timeout) as response:
        return json.loads(response.read().decode("utf-8"))


def post_json(
    base_url: str,
    path: str,
    body: Any,
    *,
    timeout: float = 20.0,
) -> Any:
    """Make a public JSON POST request and decode its response."""
    url = f"{base_url.rstrip('/')}/{path.lstrip('/')}"
    request = Request(
        url,
        data=json.dumps(body).encode("utf-8"),
        headers={
            "Accept": "application/json",
            "Content-Type": "application/json",
            "User-Agent": "quant-common-event-contract-loader/0.1",
        },
        method="POST",
    )
    with urlopen(request, timeout=timeout) as response:
        return json.loads(response.read().decode("utf-8"))


def parse_api_datetime(value: Any) -> datetime | None:
    """Parse an API timestamp or epoch value and return an aware UTC datetime."""
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return to_utc(value)
    if isinstance(value, (int, float)):
        timestamp = float(value)
        if abs(timestamp) >= 1_000_000_000_000:
            timestamp /= 1000
        return datetime.fromtimestamp(timestamp, UTC)
    if not isinstance(value, str):
        return None

    text = value.strip()
    if not text:
        return None
    try:
        timestamp = float(text)
    except ValueError:
        timestamp = None
    if timestamp is not None:
        if abs(timestamp) >= 1_000_000_000_000:
            timestamp /= 1000
        return datetime.fromtimestamp(timestamp, UTC)

    if text.endswith("Z"):
        text = f"{text[:-1]}+00:00"
    parsed = datetime.fromisoformat(text)
    # API metadata occasionally contains date-only or timezone-naive values.
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def to_utc(value: datetime) -> datetime:
    """Normalize a user-supplied aware datetime to UTC."""
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("start and end must be timezone-aware datetimes")
    return value.astimezone(UTC)


def resolve_range(
    start: datetime | None,
    end: datetime | None,
    *,
    default_start: datetime,
    default_end: datetime,
) -> tuple[datetime, datetime]:
    """Apply optional user bounds and validate a start-inclusive range."""
    start_utc = to_utc(start) if start is not None else to_utc(default_start)
    end_utc = to_utc(end) if end is not None else to_utc(default_end)
    if start_utc >= end_utc:
        raise ValueError("start must be earlier than end")
    return start_utc, end_utc


def trailing_range(
    start: datetime | None, end: datetime | None, *, duration: timedelta
) -> tuple[datetime, datetime]:
    """Resolve an explicit range or default to a trailing time window."""
    now = datetime.now(UTC)
    end_utc = to_utc(end) if end is not None else now
    start_utc = to_utc(start) if start is not None else end_utc - duration
    if start_utc >= end_utc:
        raise ValueError("start must be earlier than end")
    return start_utc, end_utc
