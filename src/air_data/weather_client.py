"""Standard-library Open-Meteo ERA5 archive HTTP client.

Provides a context-managed HTTPS client implementing
:class:`air_data.models.WeatherClientProtocol` using Python's ``http.client`` and
``urllib.parse`` modules with injectable connection/sleep hooks, exponential
backoff retries on transient failures, UTC hourly key normalization, unit
capture, and ``None`` preservation for ERA5 reanalysis lag values.
"""

from __future__ import annotations

import http.client
import json
import logging
import math
import time
import urllib.parse
from collections.abc import Callable, Mapping, Sequence
from datetime import date
from http import HTTPStatus
from typing import Any

from air_data.models import WeatherSeries
from air_data.time_utils import floor_to_hour, format_utc_iso, parse_utc_timestamp

logger = logging.getLogger(__name__)

_HTTP_OK = 200
_HTTP_TOO_MANY_REQUESTS = 429
_HTTP_SERVER_ERROR_MIN = 500
_HTTP_SERVER_ERROR_MAX = 600
_MIN_LATITUDE = -90.0
_MAX_LATITUDE = 90.0
_MIN_LONGITUDE = -180.0
_MAX_LONGITUDE = 180.0


class OpenMeteoError(Exception):
    """Base exception for Open-Meteo client and network failures."""


class OpenMeteoRateLimitError(OpenMeteoError):
    """Raised when Open-Meteo returns HTTP 429 after exhausting retries."""


class OpenMeteoAPIError(OpenMeteoError):
    """Raised when Open-Meteo returns an HTTP error or malformed JSON payload.

    Attributes:
        status_code: HTTP status code associated with the failure.
        message: Human-readable error detail extracted from the response.
    """

    def __init__(self, status_code: int, message: str) -> None:
        """Initialize an Open-Meteo API error with HTTP status code and message.

        Args:
            status_code: HTTP status code associated with the failure.
            message: Human-readable error detail extracted from the response.
        """
        self.status_code = status_code
        self.message = message
        super().__init__(f"Open-Meteo API Error {status_code}: {message}")


def _default_connection_factory(
    host: str, timeout_seconds: float
) -> http.client.HTTPSConnection:
    """Create a standard-library HTTPS connection to ``host``."""
    return http.client.HTTPSConnection(host, timeout=timeout_seconds)


def _decode_json_body(raw_body: bytes) -> Any:
    """Decode UTF-8 bytes as JSON."""
    text = raw_body.decode("utf-8")
    return json.loads(text)


def _extract_error_message(raw_body: bytes, status: int, reason: str) -> str:
    """Extract a descriptive error message from an Open-Meteo error response."""
    try:
        parsed = json.loads(raw_body.decode("utf-8", errors="replace"))
    except json.JSONDecodeError:
        text = raw_body.decode("utf-8", errors="replace").strip()
        if text:
            return text
        return _status_phrase(status, reason)

    if isinstance(parsed, Mapping):
        for field in ("reason", "detail", "message"):
            value = parsed.get(field)
            if isinstance(value, str) and value.strip():
                return value.strip()
    return _status_phrase(status, reason)


def _status_phrase(status: int, reason: str) -> str:
    """Return a fallback HTTP reason phrase for ``status``."""
    if reason:
        return reason
    try:
        return HTTPStatus(status).phrase
    except ValueError:
        return f"HTTP {status}"


def _coerce_optional_float(raw_value: Any) -> float | None:
    """Convert numeric JSON values to finite ``float`` while preserving ``None``."""
    if raw_value is None:
        return None
    if isinstance(raw_value, bool) or not isinstance(raw_value, (int, float)):
        return None
    numeric = float(raw_value)
    if not math.isfinite(numeric):
        return None
    return numeric


def _parse_weather_series(
    payload: Mapping[str, Any], hourly_variables: Sequence[str]
) -> WeatherSeries:
    """Parse an Open-Meteo JSON response into a UTC-aligned ``WeatherSeries``."""
    if payload.get("error") is True:
        reason = str(payload.get("reason", "Open-Meteo returned an error payload."))
        raise OpenMeteoAPIError(_HTTP_OK, reason)

    hourly = payload.get("hourly")
    if not isinstance(hourly, Mapping):
        raise OpenMeteoAPIError(
            _HTTP_OK, "Open-Meteo response is missing the 'hourly' object."
        )

    raw_times = hourly.get("time")
    if not isinstance(raw_times, list):
        raise OpenMeteoAPIError(
            _HTTP_OK, "Open-Meteo response is missing the 'hourly.time' list."
        )

    raw_units = payload.get("hourly_units")
    units: dict[str, str] = {}
    if isinstance(raw_units, Mapping):
        for var_name in hourly_variables:
            unit_value = raw_units.get(var_name)
            if unit_value is not None:
                units[var_name] = str(unit_value)

    records_by_hour: dict[str, dict[str, float | None]] = {}
    for index, raw_time in enumerate(raw_times):
        parsed_dt = parse_utc_timestamp(str(raw_time))
        if parsed_dt is None:
            logger.warning("Skipping unparseable Open-Meteo timestamp %r", raw_time)
            continue

        hour_key = format_utc_iso(floor_to_hour(parsed_dt))
        hour_record: dict[str, float | None] = {}
        for var_name in hourly_variables:
            series_values = hourly.get(var_name)
            raw_val = (
                series_values[index]
                if isinstance(series_values, list) and index < len(series_values)
                else None
            )
            hour_record[var_name] = _coerce_optional_float(raw_val)

        records_by_hour[hour_key] = hour_record

    return WeatherSeries(records_by_hour=records_by_hour, units=units)


class OpenMeteoClient:
    """Context-managed HTTPS client for the Open-Meteo ERA5 historical archive API.

    Attributes:
        host: Open-Meteo API hostname (without URL scheme).
        api_path: Endpoint path (for example, ``"/v1/archive"``).
        timeout_seconds: Per-request HTTPS timeout in seconds.
        max_retries: Maximum retry attempts on HTTP 429, 5xx, or ``OSError``.
        retry_backoff_seconds: Base delay in seconds for exponential backoff.
    """

    def __init__(
        self,
        host: str,
        api_path: str,
        timeout_seconds: float,
        max_retries: int,
        retry_backoff_seconds: float,
        *,
        connection_factory: Callable[[str, float], Any] | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        """Initialize and validate an Open-Meteo ERA5 archive HTTPS client.

        Args:
            host: Non-empty Open-Meteo API hostname without URL scheme.
            api_path: Non-empty endpoint path (prefixed with ``/`` if omitted).
            timeout_seconds: Finite per-request HTTPS timeout in seconds
                (must be ``> 0``; booleans are rejected).
            max_retries: Maximum retry attempts on HTTP 429, 5xx, or network
                errors (integer ``>= 0``; booleans are rejected).
            retry_backoff_seconds: Base exponential backoff delay in seconds
                (finite number ``>= 0``; booleans are rejected).
            connection_factory: Optional callable ``(host, timeout_seconds) -> conn``
                used to open HTTPS connections (defaults to
                ``http.client.HTTPSConnection``).
            sleep_fn: Sleep callable ``(seconds) -> None`` invoked between
                retries (defaults to ``time.sleep``).

        Raises:
            ValueError: If ``host`` or ``api_path`` is blank/non-string, or if
                ``timeout_seconds <= 0``, ``max_retries < 0``,
                ``retry_backoff_seconds < 0``, or any numeric bound is invalid.
        """
        if not isinstance(host, str) or not host.strip():
            raise ValueError("Open-Meteo host must be a non-empty string.")
        if not isinstance(api_path, str) or not api_path.strip():
            raise ValueError("Open-Meteo api_path must be a non-empty string.")
        if (
            isinstance(timeout_seconds, bool)
            or not isinstance(timeout_seconds, (int, float))
            or not math.isfinite(timeout_seconds)
            or timeout_seconds <= 0.0
        ):
            raise ValueError(
                f"timeout_seconds must be a finite number > 0, got {timeout_seconds}."
            )
        if isinstance(max_retries, bool) or not isinstance(max_retries, int) or max_retries < 0:
            raise ValueError(f"max_retries must be >= 0, got {max_retries}.")
        if (
            isinstance(retry_backoff_seconds, bool)
            or not isinstance(retry_backoff_seconds, (int, float))
            or not math.isfinite(retry_backoff_seconds)
            or retry_backoff_seconds < 0.0
        ):
            raise ValueError(
                f"retry_backoff_seconds must be a finite number >= 0, got {retry_backoff_seconds}."
            )

        cleaned_path = api_path.strip()
        self.host = host.strip()
        self.api_path = (
            cleaned_path if cleaned_path.startswith("/") else f"/{cleaned_path}"
        )
        self.timeout_seconds = float(timeout_seconds)
        self.max_retries = int(max_retries)
        self.retry_backoff_seconds = float(retry_backoff_seconds)
        self._headers = {"Accept": "application/json"}
        self._connection_factory = (
            connection_factory
            if connection_factory is not None
            else _default_connection_factory
        )
        self._sleep_fn = sleep_fn
        self._conn: Any | None = None

    def connect(self) -> None:
        """Open an HTTPS connection if one is not already active."""
        if self._conn is None:
            logger.debug(
                "Connecting to Open-Meteo host %s (timeout=%.2fs)",
                self.host,
                self.timeout_seconds,
            )
            self._conn = self._connection_factory(self.host, self.timeout_seconds)

    def close(self) -> None:
        """Close the active HTTPS connection if present."""
        if self._conn is not None:
            try:
                self._conn.close()
                logger.debug("Closed Open-Meteo HTTPS connection.")
            except Exception as exc:
                logger.warning("Error closing Open-Meteo connection: %s", exc)
            finally:
                self._conn = None

    def __enter__(self) -> OpenMeteoClient:
        """Enter context manager and establish the HTTPS connection."""
        self.connect()
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        """Exit context manager and close the HTTPS connection."""
        self.close()

    def _validate_fetch_args(
        self,
        latitude: float,
        longitude: float,
        start_date: date,
        end_date: date,
        hourly_variables: Sequence[str],
        timezone: str,
        wind_speed_unit: str,
    ) -> list[str]:
        """Validate fetch inputs and return cleaned hourly variable names."""
        if (
            isinstance(latitude, bool)
            or not isinstance(latitude, (int, float))
            or not math.isfinite(latitude)
            or not (_MIN_LATITUDE <= latitude <= _MAX_LATITUDE)
        ):
            raise ValueError(
                f"latitude must be within [{_MIN_LATITUDE}, {_MAX_LATITUDE}], got {latitude}."
            )
        if (
            isinstance(longitude, bool)
            or not isinstance(longitude, (int, float))
            or not math.isfinite(longitude)
            or not (_MIN_LONGITUDE <= longitude <= _MAX_LONGITUDE)
        ):
            raise ValueError(
                f"longitude must be within [{_MIN_LONGITUDE}, {_MAX_LONGITUDE}], got {longitude}."
            )
        if start_date > end_date:
            raise ValueError(
                f"start_date ({start_date}) must be <= end_date ({end_date})."
            )
        if not hourly_variables:
            raise ValueError("hourly_variables must not be empty.")
        cleaned_vars = [var.strip() for var in hourly_variables if var.strip()]
        if len(cleaned_vars) != len(hourly_variables):
            raise ValueError("hourly_variables must contain non-empty variable names.")
        if not isinstance(timezone, str) or not timezone.strip():
            raise ValueError("timezone must be a non-empty string.")
        if not isinstance(wind_speed_unit, str) or not wind_speed_unit.strip():
            raise ValueError("wind_speed_unit must be a non-empty string.")
        return cleaned_vars

    def _sleep_before_retry(self, attempt: int, reason: str) -> None:
        """Compute exponential backoff delay and pause before the next retry."""
        delay = self.retry_backoff_seconds * (2**attempt)
        logger.warning(
            "Open-Meteo request failed (%s); retrying in %.2fs (attempt %d/%d)",
            reason,
            delay,
            attempt + 1,
            self.max_retries,
        )
        self._sleep_fn(delay)

    def _request_json(self, endpoint: str) -> Mapping[str, Any]:
        """Execute GET ``endpoint`` with exponential backoff retries on transient errors."""
        for attempt in range(self.max_retries + 1):
            self.connect()
            assert self._conn is not None
            try:
                self._conn.request("GET", endpoint, headers=self._headers)
                response = self._conn.getresponse()
                raw_body = response.read()
            except (OSError, http.client.HTTPException) as exc:
                self.close()
                if attempt < self.max_retries:
                    self._sleep_before_retry(attempt, str(exc))
                    continue
                raise OpenMeteoError(
                    f"Network error requesting Open-Meteo {endpoint}: {exc}"
                ) from exc

            status = int(response.status)
            if status == _HTTP_OK:
                try:
                    decoded = _decode_json_body(raw_body)
                except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                    raise OpenMeteoAPIError(
                        status, f"Invalid JSON payload from Open-Meteo: {exc}"
                    ) from exc
                if not isinstance(decoded, Mapping):
                    raise OpenMeteoAPIError(
                        status, "Expected JSON object payload from Open-Meteo."
                    )
                return decoded

            reason = getattr(response, "reason", "")
            message = _extract_error_message(raw_body, status, str(reason))

            if status == _HTTP_TOO_MANY_REQUESTS:
                self.close()
                if attempt < self.max_retries:
                    self._sleep_before_retry(attempt, f"HTTP {status}")
                    continue
                raise OpenMeteoRateLimitError(
                    f"Open-Meteo rate limit exceeded (HTTP 429): {message}"
                )

            if _HTTP_SERVER_ERROR_MIN <= status < _HTTP_SERVER_ERROR_MAX:
                self.close()
                if attempt < self.max_retries:
                    self._sleep_before_retry(attempt, f"HTTP {status}")
                    continue
                raise OpenMeteoAPIError(status, message)

            raise OpenMeteoAPIError(status, message)

        raise OpenMeteoError("Open-Meteo retry loop exited unexpectedly.")

    def fetch_hourly(
        self,
        latitude: float,
        longitude: float,
        start_date: date,
        end_date: date,
        hourly_variables: Sequence[str],
        *,
        timezone: str,
        wind_speed_unit: str,
    ) -> WeatherSeries:
        """Fetch hourly meteorological variables for coordinates and UTC date span.

        Args:
            latitude: WGS84 latitude in decimal degrees within ``[-90, 90]``.
            longitude: WGS84 longitude in decimal degrees within ``[-180, 180]``.
            start_date: Inclusive UTC start date.
            end_date: Inclusive UTC end date.
            hourly_variables: Ordered Open-Meteo hourly variable names.
            timezone: Open-Meteo timezone parameter (e.g., ``"GMT"`` or
                ``"UTC"``). Must resolve to UTC/GMT because Open-Meteo returns
                naive ``YYYY-MM-DDTHH:MM`` timestamps that are parsed and
                aligned as UTC; non-UTC timezones would silently misalign
                weather hours.
            wind_speed_unit: Open-Meteo wind speed unit code (e.g., ``"ms"``).

        Returns:
            ``WeatherSeries`` keyed by ``YYYY-MM-DDTHH:00:00`` UTC timestamps,
            preserving ``None`` values and observed ``hourly_units``.

        Raises:
            ValueError: If coordinates, date span, variable arguments,
                ``timezone``, or ``wind_speed_unit`` are invalid.
            OpenMeteoRateLimitError: If HTTP 429 persists past ``max_retries``.
            OpenMeteoAPIError: If Open-Meteo returns an HTTP error or invalid JSON.
            OpenMeteoError: If network errors persist past ``max_retries``.
        """
        cleaned_vars = self._validate_fetch_args(
            latitude=latitude,
            longitude=longitude,
            start_date=start_date,
            end_date=end_date,
            hourly_variables=hourly_variables,
            timezone=timezone,
            wind_speed_unit=wind_speed_unit,
        )
        query = urllib.parse.urlencode(
            {
                "latitude": latitude,
                "longitude": longitude,
                "start_date": start_date.isoformat(),
                "end_date": end_date.isoformat(),
                "hourly": ",".join(cleaned_vars),
                "timezone": timezone.strip(),
                "wind_speed_unit": wind_speed_unit.strip(),
            }
        )
        endpoint = f"{self.api_path}?{query}"
        payload = self._request_json(endpoint)
        return _parse_weather_series(payload, cleaned_vars)
