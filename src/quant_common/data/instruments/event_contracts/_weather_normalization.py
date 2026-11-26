"""Shared parsing helpers for standardized temperature-ladder rows."""

import re
from decimal import Decimal, InvalidOperation
from typing import Any

_NUMBER = r"-?\d+(?:\.\d+)?"
_RANGE_PATTERNS = (
    re.compile(
        rf"\bbetween\s+({_NUMBER})\s*(?:°\s*[FC])?\s*(?:-|–|—|to|and)\s*({_NUMBER})",
        re.IGNORECASE,
    ),
    re.compile(
        rf"(?<![\w.])({_NUMBER})\s*°?\s*(?:-|–|—|to)\s*({_NUMBER})\s*°?",
        re.IGNORECASE,
    ),
)


def parse_temperature_bucket(
    raw_label: str | None, *, default_unit: str = "F"
) -> dict[str, Any]:
    """Parse a market label into inclusive/exclusive Fahrenheit bounds.

    Bounds describe the temperature values named by the contract. The raw
    label is kept by the caller; unrecognized wording returns null bounds
    rather than guessing.
    """
    unit = default_unit.upper()
    if unit not in {"F", "C"}:
        raise ValueError("default_unit must be 'F' or 'C'")
    text = (raw_label or "").replace("−", "-").replace("º", "°")
    if not text.strip():
        return _unparsed_bucket()

    unit_match = re.search(r"°\s*([FC])\b|\b([FC])\b", text, re.IGNORECASE)
    if unit_match:
        unit = (unit_match.group(1) or unit_match.group(2)).upper()

    for pattern in _RANGE_PATTERNS:
        match = pattern.search(text)
        if match:
            lower = _to_fahrenheit(_decimal(match.group(1)), unit)
            upper = _to_fahrenheit(_decimal(match.group(2)), unit)
            if lower > upper:
                lower, upper = upper, lower
            return _bucket(
                lower=lower,
                upper=upper,
                lower_inclusive=True,
                upper_inclusive=True,
            )

    lower_match = re.search(
        rf"({_NUMBER})\s*°?\s*(?:[FC]\s*)?(?:or\s+(?:above|higher|more)|or\s+greater|and\s+above)",
        text,
        re.IGNORECASE,
    )
    if lower_match:
        return _bucket(
            lower=_to_fahrenheit(_decimal(lower_match.group(1)), unit),
            upper=None,
            lower_inclusive=True,
            upper_inclusive=None,
        )

    upper_match = re.search(
        rf"({_NUMBER})\s*°?\s*(?:[FC]\s*)?(?:or\s+(?:below|less|lower)|and\s+below)",
        text,
        re.IGNORECASE,
    )
    if upper_match:
        return _bucket(
            lower=None,
            upper=_to_fahrenheit(_decimal(upper_match.group(1)), unit),
            lower_inclusive=None,
            upper_inclusive=True,
        )

    operator_match = re.search(rf"(<=|>=|<|>)\s*({_NUMBER})", text)
    if operator_match:
        operator, raw_bound = operator_match.groups()
        bound = _to_fahrenheit(_decimal(raw_bound), unit)
        if operator in {"<", "<="}:
            return _bucket(
                lower=None,
                upper=bound,
                lower_inclusive=None,
                upper_inclusive=operator == "<=",
            )
        return _bucket(
            lower=bound,
            upper=None,
            lower_inclusive=operator == ">=",
            upper_inclusive=None,
        )

    lower_only_match = re.search(
        rf"(?:at\s+least|at\s+or\s+above)\s+({_NUMBER})", text, re.IGNORECASE
    )
    if lower_only_match:
        return _bucket(
            lower=_to_fahrenheit(_decimal(lower_only_match.group(1)), unit),
            upper=None,
            lower_inclusive=True,
            upper_inclusive=None,
        )

    upper_only_match = re.search(
        rf"(?:at\s+most|up\s+to|no\s+more\s+than)\s+({_NUMBER})",
        text,
        re.IGNORECASE,
    )
    if upper_only_match:
        return _bucket(
            lower=None,
            upper=_to_fahrenheit(_decimal(upper_only_match.group(1)), unit),
            lower_inclusive=None,
            upper_inclusive=True,
        )

    exact_match = re.search(
        rf"(?:exactly|equal\s+to|be)\s+({_NUMBER})\s*°?\s*(?:[FC])?\b",
        text,
        re.IGNORECASE,
    )
    if exact_match:
        bound = _to_fahrenheit(_decimal(exact_match.group(1)), unit)
        return _bucket(
            lower=bound,
            upper=bound,
            lower_inclusive=True,
            upper_inclusive=True,
        )

    return _unparsed_bucket()


def _decimal(value: str) -> Decimal:
    try:
        return Decimal(value)
    except InvalidOperation as error:
        raise ValueError(f"Invalid temperature bound {value!r}") from error


def _to_fahrenheit(value: Decimal, unit: str) -> Decimal:
    if unit == "F":
        return value
    return value * Decimal(9) / Decimal(5) + Decimal(32)


def _bucket(
    *,
    lower: Decimal | None,
    upper: Decimal | None,
    lower_inclusive: bool | None,
    upper_inclusive: bool | None,
) -> dict[str, Any]:
    return {
        "temp_bucket_lower": float(lower) if lower is not None else None,
        "temp_bucket_upper": float(upper) if upper is not None else None,
        "temp_bucket_lower_inclusive": lower_inclusive,
        "temp_bucket_upper_inclusive": upper_inclusive,
        "temp_bucket_unit": "F",
        "temp_bucket_parse_status": "parsed",
    }


def _unparsed_bucket() -> dict[str, Any]:
    return {
        "temp_bucket_lower": None,
        "temp_bucket_upper": None,
        "temp_bucket_lower_inclusive": None,
        "temp_bucket_upper_inclusive": None,
        "temp_bucket_unit": "F",
        "temp_bucket_parse_status": "unparsed",
    }
