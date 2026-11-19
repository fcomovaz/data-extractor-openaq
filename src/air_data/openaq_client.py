"""Standard-library OpenAQ v3 HTTPS client.

Provides a context-managed HTTPS client implementing
:class:`air_data.models.OpenAQClientProtocol` using Python's ``http.client`` and
``urllib.parse`` modules with typed exceptions for authentication, rate
limiting, API errors, and network failures.
"""

from __future__ import annotations

import http.client
import json
import logging
import math
import urllib.parse
from collections.abc import Callable, Mapping
from http import HTTPStatus
from typing import Any

logger = logging.getLogger(__name__)

_HTTP_OK = 200
_HTTP_UNAUTHORIZED = 401
_HTTP_FORBIDDEN = 403
_HTTP_TOO_MANY_REQUESTS = 429


class OpenAQError(Exception):
    """Base exception for OpenAQ client and network failures."""


class AuthenticationError(OpenAQError):
    """Raised when OpenAQ rejects credentials (HTTP 401 or 403)."""


class RateLimitError(OpenAQError):
    """Raised when OpenAQ rate limits requests (HTTP 429)."""


class OpenAQAPIError(OpenAQError):
    """Raised for non-success HTTP status codes or malformed OpenAQ JSON payloads.

    Attributes:
        status_code: HTTP status code returned by OpenAQ.
        message: Human-readable error detail extracted from the response.
    """

    def __init__(self, status_code: int, message: str) -> None:
        """Initialize an OpenAQ API error with HTTP status code and message.

        Args:
            status_code: HTTP status code associated with the failure.
            message: Human-readable error detail extracted from the response.
        """
        self.status_code = status_code
        self.message = message
        super().__init__(f"OpenAQ API Error {status_code}: {message}")


def _default_connection_factory(
    host: str, timeout_seconds: float
) -> http.client.HTTPSConnection:
    """Create a standard-library HTTPS connection to ``host``."""
    return http.client.HTTPSConnection(host, timeout=timeout_seconds)


def _status_phrase(status: int, reason: str) -> str:
    """Return a fallback HTTP reason phrase for ``status``."""
    if reason:
        return reason
    try:
        return HTTPStatus(status).phrase
    except ValueError:
        return f"HTTP {status}"


def _extract_error_message(raw_body: bytes, status: int, reason: str) -> str:
    """Extract a readable error detail string from an OpenAQ error payload."""
    try:
        parsed = json.loads(raw_body.decode("utf-8", errors="replace"))
    except json.JSONDecodeError:
        text = raw_body.decode("utf-8", errors="replace").strip()
        return text if text else _status_phrase(status, reason)

    if isinstance(parsed, Mapping):
        detail = parsed.get("detail")
        if isinstance(detail, list) and detail:
            first_item = detail[0]
            if isinstance(first_item, Mapping) and "msg" in first_item:
                return str(first_item["msg"])
        if isinstance(detail, str) and detail.strip():
            return detail.strip()
        message = parsed.get("message")
        if isinstance(message, str) and message.strip():
            return message.strip()

    return _status_phrase(status, reason)


class OpenAQClient:
    """Context-managed HTTPS client for the OpenAQ v3 REST API.

    Attributes:
        host: OpenAQ API hostname (without URL scheme).
        timeout_seconds: Per-request HTTPS timeout in seconds.
    """

    def __init__(
        self,
        api_key: str,
        host: str,
        timeout_seconds: float,
        *,
        connection_factory: Callable[[str, float], Any] | None = None,
    ) -> None:
        """Initialize and validate an OpenAQ v3 HTTPS client.

        Args:
            api_key: Non-empty OpenAQ API key sent via the ``X-API-Key`` header.
            host: Non-empty OpenAQ API hostname without URL scheme.
            timeout_seconds: Finite per-request HTTPS timeout in seconds
                (must be ``> 0``; booleans are rejected).
            connection_factory: Optional callable ``(host, timeout_seconds) -> conn``
                used to open HTTPS connections (defaults to
                ``http.client.HTTPSConnection``).

        Raises:
            ValueError: If ``api_key`` or ``host`` is blank/non-string, or if
                ``timeout_seconds`` is boolean, non-numeric, non-finite, or
                ``<= 0``.
        """
        if not isinstance(api_key, str) or not api_key.strip():
            raise ValueError("OpenAQ api_key must be a non-empty string.")
        if not isinstance(host, str) or not host.strip():
            raise ValueError("OpenAQ host must be a non-empty string.")
        if (
            isinstance(timeout_seconds, bool)
            or not isinstance(timeout_seconds, (int, float))
            or not math.isfinite(timeout_seconds)
            or timeout_seconds <= 0.0
        ):
            raise ValueError(
                f"timeout_seconds must be a finite number > 0, got {timeout_seconds}."
            )

        self.host = host.strip()
        self.timeout_seconds = float(timeout_seconds)
        self._headers = {
            "X-API-Key": api_key.strip(),
            "Accept": "application/json",
        }
        self._connection_factory = (
            connection_factory
            if connection_factory is not None
            else _default_connection_factory
        )
        self._conn: Any | None = None

    def connect(self) -> None:
        """Open an HTTPS connection if one is not already active."""
        if self._conn is None:
            logger.debug(
                "Connecting to OpenAQ host %s (timeout=%.2fs)",
                self.host,
                self.timeout_seconds,
            )
            self._conn = self._connection_factory(self.host, self.timeout_seconds)

    def close(self) -> None:
        """Close the active HTTPS connection if present."""
        if self._conn is not None:
            try:
                self._conn.close()
                logger.debug("Closed OpenAQ HTTPS connection.")
            except Exception as exc:
                logger.warning("Error closing OpenAQ connection: %s", exc)
            finally:
                self._conn = None

    def __enter__(self) -> OpenAQClient:
        """Enter context manager and establish the HTTPS connection."""
        self.connect()
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        """Exit context manager and close the HTTPS connection."""
        self.close()

    def _get_json(self, endpoint: str) -> dict[str, Any]:
        """Execute an OpenAQ GET request and return the decoded JSON object."""
        self.connect()
        assert self._conn is not None

        try:
            self._conn.request("GET", endpoint, headers=self._headers)
            response = self._conn.getresponse()
            raw_body = response.read()
        except (OSError, http.client.HTTPException) as exc:
            self.close()
            raise OpenAQError(f"Network error requesting {endpoint}: {exc}") from exc

        status = int(response.status)
        if status != _HTTP_OK:
            reason = getattr(response, "reason", "")
            error_msg = _extract_error_message(raw_body, status, str(reason))
            logger.error("OpenAQ HTTP %d on %s: %s", status, endpoint, error_msg)

            if status in (_HTTP_UNAUTHORIZED, _HTTP_FORBIDDEN):
                raise AuthenticationError(
                    f"Authentication failed ({status}): {error_msg}"
                )
            if status == _HTTP_TOO_MANY_REQUESTS:
                raise RateLimitError(f"Rate limit exceeded (429): {error_msg}")
            raise OpenAQAPIError(status, error_msg)

        try:
            decoded = json.loads(raw_body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise OpenAQAPIError(
                status, f"Invalid JSON payload from OpenAQ: {exc}"
            ) from exc

        if not isinstance(decoded, dict):
            raise OpenAQAPIError(status, "Expected JSON object payload from OpenAQ.")

        return decoded

    def get_location(self, location_id: str) -> dict[str, Any]:
        """Fetch location metadata and attached sensors for an OpenAQ station.

        Args:
            location_id: OpenAQ station/location identifier.

        Returns:
            Decoded location metadata dictionary from ``results[0]``.

        Raises:
            ValueError: If ``location_id`` is blank.
            OpenAQError: If no location results are returned or network fails.
            AuthenticationError: On HTTP 401 or 403 responses.
            RateLimitError: On HTTP 429 responses.
            OpenAQAPIError: On other HTTP errors or malformed JSON responses.
        """
        if not isinstance(location_id, (str, int)) or isinstance(location_id, bool):
            raise ValueError("location_id must be a non-empty string or integer.")
        cleaned_id = str(location_id).strip()
        if not cleaned_id:
            raise ValueError("location_id must be a non-empty string.")

        encoded_id = urllib.parse.quote(cleaned_id, safe="")
        payload = self._get_json(f"/v3/locations/{encoded_id}")
        results = payload.get("results")
        if not isinstance(results, list) or not results:
            raise OpenAQError(f"No results found for location {cleaned_id}")
        first = results[0]
        if not isinstance(first, dict):
            raise OpenAQAPIError(
                _HTTP_OK, f"Malformed location entry in OpenAQ response for {cleaned_id}"
            )
        return first

    def get_sensor_measurements(
        self,
        sensor_id: str,
        *,
        page: int,
        limit: int,
        datetime_from: str | None = None,
        datetime_to: str | None = None,
    ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        """Fetch one page of measurements for a single OpenAQ sensor.

        Args:
            sensor_id: OpenAQ sensor identifier.
            page: 1-based page index (``>= 1``).
            limit: Maximum records requested per page (``>= 1``).
            datetime_from: Optional inclusive UTC ISO start timestamp filter.
            datetime_to: Optional inclusive UTC ISO end timestamp filter.

        Returns:
            Tuple of ``(meta, results)`` extracted from the OpenAQ JSON payload.

        Raises:
            ValueError: If ``sensor_id`` is blank or ``page``/``limit`` are ``< 1``.
            AuthenticationError: On HTTP 401 or 403 responses.
            RateLimitError: On HTTP 429 responses.
            OpenAQAPIError: On other HTTP errors or malformed JSON responses.
            OpenAQError: On transport/network failures.
        """
        if not isinstance(sensor_id, (str, int)) or isinstance(sensor_id, bool):
            raise ValueError("sensor_id must be a non-empty string or integer.")
        cleaned_id = str(sensor_id).strip()
        if not cleaned_id:
            raise ValueError("sensor_id must be a non-empty string.")
        if isinstance(page, bool) or not isinstance(page, int) or page < 1:
            raise ValueError(f"page must be >= 1, got {page}.")
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
            raise ValueError(f"limit must be >= 1, got {limit}.")

        params: dict[str, str | int] = {
            "limit": limit,
            "page": page,
        }
        if datetime_from is not None and datetime_from.strip():
            params["datetime_from"] = datetime_from.strip()
        if datetime_to is not None and datetime_to.strip():
            params["datetime_to"] = datetime_to.strip()

        encoded_id = urllib.parse.quote(cleaned_id, safe="")
        query = urllib.parse.urlencode(params)
        payload = self._get_json(f"/v3/sensors/{encoded_id}/measurements?{query}")

        raw_meta = payload.get("meta")
        if raw_meta is None:
            meta: dict[str, Any] = {}
        elif isinstance(raw_meta, dict):
            meta = raw_meta
        else:
            raise OpenAQAPIError(_HTTP_OK, "Malformed 'meta' field in OpenAQ payload.")

        raw_results = payload.get("results")
        if raw_results is None:
            results: list[dict[str, Any]] = []
        elif isinstance(raw_results, list) and all(
            isinstance(item, dict) for item in raw_results
        ):
            results = raw_results
        else:
            raise OpenAQAPIError(
                _HTTP_OK, "Malformed 'results' field in OpenAQ payload."
            )

        return meta, results
