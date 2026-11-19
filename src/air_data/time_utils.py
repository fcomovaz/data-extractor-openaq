"""Pure UTC timestamp parsing, hourly alignment, and date-window helpers.

All timestamps handled by this module are interpreted in Coordinated Universal
Time (UTC). Parsed datetimes are returned as naive UTC ``datetime`` instances
and formatted without offset suffixes unless explicitly specified (e.g.,
``compute_relative_start_iso`` returns ``YYYY-MM-DDTHH:MM:SSZ`` for OpenAQ API
query parameters).
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone

logger = logging.getLogger(__name__)

_ISO_UTC_FORMAT = "%Y-%m-%dT%H:%M:%S"


def _to_naive_utc(dt: datetime) -> datetime:
    """Convert an aware datetime to naive UTC, or return naive datetimes as-is."""
    if dt.tzinfo is not None:
        return dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt


def parse_utc_timestamp(raw: str) -> datetime | None:
    """Parse an ISO-8601 timestamp string into a naive UTC ``datetime``.

    Supports trailing ``Z`` suffixes, explicit timezone offsets (converted to
    UTC), space or ``T`` date-time separators, fractional seconds, and
    minute-resolution timestamps such as Open-Meteo ``YYYY-MM-DDTHH:MM`` entries.
    Naive timestamp strings without ``Z`` or an explicit offset are assumed to
    be in UTC.

    Args:
        raw: Raw timestamp string to parse.

    Returns:
        Naive UTC ``datetime`` if parsing succeeds, otherwise ``None``.
    """
    if not raw:
        return None

    cleaned = raw.strip()
    if not cleaned:
        return None

    try:
        parsed = datetime.fromisoformat(cleaned)
    except ValueError:
        logger.debug("Unable to parse UTC timestamp from %r", raw)
        return None

    return _to_naive_utc(parsed)


def floor_to_hour(dt: datetime) -> datetime:
    """Floor a datetime to the start of its hour.

    Args:
        dt: Input ``datetime`` value (naive UTC or timezone-aware).

    Returns:
        A ``datetime`` with ``minute``, ``second``, and ``microsecond`` set to 0,
        preserving any existing ``tzinfo``.
    """
    return dt.replace(minute=0, second=0, microsecond=0)


def format_utc_iso(dt: datetime) -> str:
    """Format a datetime as a second-precision UTC ISO string without ``Z``.

    Args:
        dt: Input ``datetime`` (naive datetimes are assumed to be UTC; aware
            datetimes are converted to UTC before formatting).

    Returns:
        Timestamp formatted as ``YYYY-MM-DDTHH:MM:SS``.
    """
    return _to_naive_utc(dt).strftime(_ISO_UTC_FORMAT)


def compute_relative_start_iso(
    *,
    now_utc: datetime,
    months: int | None,
    years: int | None,
    days_per_month: int,
    days_per_year: int,
) -> str | None:
    """Compute a relative UTC start timestamp for OpenAQ query filtering.

    Uses a fixed-day lookback rather than calendar-month or leap-year
    arithmetic, subtracting ``months * days_per_month`` or
    ``years * days_per_year`` days from ``now_utc``.

    Args:
        now_utc: Reference current UTC timestamp (naive UTC or timezone-aware).
        months: Number of months to look back, or ``None``. Mutually exclusive
            with ``years``.
        years: Number of years to look back, or ``None``. Mutually exclusive
            with ``months``.
        days_per_month: Configured number of days per month from TOML config.
        days_per_year: Configured number of days per year from TOML config.

    Returns:
        UTC start timestamp formatted as ``YYYY-MM-DDTHH:MM:SSZ``, or ``None``
        if both ``months`` and ``years`` are ``None``.

    Raises:
        ValueError: If both ``months`` and ``years`` are provided, or if any
            supplied count or day multiplier is not positive.
    """
    if months is not None and years is not None:
        raise ValueError("Specify either 'months' or 'years', not both.")
    if days_per_month <= 0:
        raise ValueError(f"days_per_month must be positive, got {days_per_month}.")
    if days_per_year <= 0:
        raise ValueError(f"days_per_year must be positive, got {days_per_year}.")

    if months is None and years is None:
        return None

    if months is not None:
        if months <= 0:
            raise ValueError(f"months must be positive, got {months}.")
        lookback_days = months * days_per_month
    else:
        assert years is not None
        if years <= 0:
            raise ValueError(f"years must be positive, got {years}.")
        lookback_days = years * days_per_year

    start_dt = _to_naive_utc(now_utc) - timedelta(days=lookback_days)
    return f"{format_utc_iso(start_dt)}Z"
