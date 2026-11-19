"""Tests for the stdlib OpenAQ v3 HTTPS client."""

from __future__ import annotations

import http.client
import json
import logging
from dataclasses import dataclass
from typing import Any
from urllib.parse import parse_qs, urlsplit

import pytest

from air_data.models import OpenAQClientProtocol
from air_data.openaq_client import (
    AuthenticationError,
    OpenAQAPIError,
    OpenAQClient,
    OpenAQError,
    RateLimitError,
)


@dataclass(frozen=True, slots=True)
class FakeHTTPResponse:
    """Minimal in-memory response mimicking ``http.client.HTTPResponse``."""

    status: int
    body: bytes
    reason: str = ""

    def read(self) -> bytes:
        """Return raw response payload bytes."""
        return self.body


class FakeHTTPSConnection:
    """In-memory connection stub recording requests without opening sockets."""

    def __init__(self, outcomes: list[FakeHTTPResponse | BaseException]) -> None:
        self._outcomes = list(outcomes)
        self.requests: list[tuple[str, str, dict[str, str]]] = []
        self.closed = False

    def request(
        self,
        method: str,
        url: str,
        headers: dict[str, str] | None = None,
    ) -> None:
        """Record an outgoing HTTP request."""
        self.requests.append((method, url, dict(headers or {})))

    def getresponse(self) -> FakeHTTPResponse:
        """Pop and return the next queued response or raise queued exception."""
        if not self._outcomes:
            raise AssertionError("FakeHTTPSConnection ran out of queued outcomes.")
        outcome = self._outcomes.pop(0)
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome

    def close(self) -> None:
        """Mark the fake connection as closed."""
        self.closed = True


def _json_response(
    status: int, payload: dict[str, Any], reason: str = ""
) -> FakeHTTPResponse:
    return FakeHTTPResponse(
        status=status,
        body=json.dumps(payload).encode("utf-8"),
        reason=reason,
    )


def test_openaq_get_location_and_measurements_build_encoded_urls() -> None:
    """Location and measurements calls build URL-encoded endpoints and headers."""
    location_payload = {
        "meta": {"found": 1},
        "results": [
            {
                "id": 235220,
                "name": "Félix Osores",
                "coordinates": {"longitude": -100.44, "latitude": 20.64},
                "sensors": [{"id": 9001, "parameter": {"name": "pm25", "units": "µg/m³"}}],
            }
        ],
    }
    measurements_payload = {
        "meta": {"found": 2, "limit": 500, "page": 3},
        "results": [
            {
                "value": 14.2,
                "period": {"datetimeFrom": {"utc": "2025-01-01T00:00:00Z"}},
            }
        ],
    }
    conn = FakeHTTPSConnection(
        [
            _json_response(200, location_payload),
            _json_response(200, measurements_payload),
        ]
    )
    factory_calls: list[tuple[str, float]] = []

    def connection_factory(host: str, timeout: float) -> FakeHTTPSConnection:
        factory_calls.append((host, timeout))
        return conn

    client = OpenAQClient(
        api_key="secret-openaq-key",
        host="api.openaq.org",
        timeout_seconds=25.0,
        connection_factory=connection_factory,
    )
    proto_client: OpenAQClientProtocol = client

    with client:
        location = proto_client.get_location("235220")
        meta, results = proto_client.get_sensor_measurements(
            "9001",
            page=3,
            limit=500,
            datetime_from="2025-01-01T00:00:00Z",
            datetime_to="2025-02-01T00:00:00Z",
        )

    assert conn.closed is True
    assert factory_calls == [("api.openaq.org", 25.0)]
    assert len(conn.requests) == 2

    loc_method, loc_url, loc_headers = conn.requests[0]
    assert loc_method == "GET"
    assert loc_url == "/v3/locations/235220"
    assert loc_headers == {
        "X-API-Key": "secret-openaq-key",
        "Accept": "application/json",
    }
    assert location["name"] == "Félix Osores"

    meas_method, meas_url, meas_headers = conn.requests[1]
    assert meas_method == "GET"
    assert meas_headers["X-API-Key"] == "secret-openaq-key"
    parsed = urlsplit(meas_url)
    assert parsed.path == "/v3/sensors/9001/measurements"
    assert "%3A" in parsed.query
    assert parse_qs(parsed.query) == {
        "limit": ["500"],
        "page": ["3"],
        "datetime_from": ["2025-01-01T00:00:00Z"],
        "datetime_to": ["2025-02-01T00:00:00Z"],
    }
    assert meta == {"found": 2, "limit": 500, "page": 3}
    assert len(results) == 1
    assert results[0]["value"] == 14.2


def test_openaq_measurements_omit_optional_date_params_when_none() -> None:
    """Optional datetime_from and datetime_to are omitted from query string when None."""
    conn = FakeHTTPSConnection(
        [_json_response(200, {"meta": {"found": 0}, "results": []})]
    )
    client = OpenAQClient(
        api_key="key",
        host="api.openaq.org",
        timeout_seconds=10.0,
        connection_factory=lambda _h, _t: conn,
    )
    meta, results = client.get_sensor_measurements("123", page=1, limit=1000)
    _, url, _ = conn.requests[0]
    parsed = urlsplit(url)
    assert parsed.path == "/v3/sensors/123/measurements"
    assert parse_qs(parsed.query) == {"limit": ["1000"], "page": ["1"]}
    assert meta == {"found": 0}
    assert results == []


@pytest.mark.parametrize(
    ("status", "payload", "expected_exc"),
    [
        (401, {"detail": "Invalid credentials"}, AuthenticationError),
        (403, {"detail": "Forbidden"}, AuthenticationError),
        (429, {"detail": "Too many requests"}, RateLimitError),
        (500, {"detail": [{"msg": "Internal error"}]}, OpenAQAPIError),
        (404, {"message": "Not found"}, OpenAQAPIError),
    ],
)
def test_openaq_maps_401_403_429_and_500_to_typed_errors(
    status: int,
    payload: dict[str, Any],
    expected_exc: type[OpenAQError],
) -> None:
    """HTTP error codes map deterministically to typed OpenAQError subclasses."""
    conn = FakeHTTPSConnection([_json_response(status, payload)])
    client = OpenAQClient(
        api_key="key",
        host="api.openaq.org",
        timeout_seconds=10.0,
        connection_factory=lambda _h, _t: conn,
    )

    with pytest.raises(expected_exc) as exc_info:
        client.get_location("235220")

    assert isinstance(exc_info.value, OpenAQError)
    if expected_exc is OpenAQAPIError:
        assert isinstance(exc_info.value, OpenAQAPIError)
        assert exc_info.value.status_code == status
        assert exc_info.value.message


def test_openaq_get_location_raises_on_empty_results() -> None:
    """Empty results array for get_location raises OpenAQError."""
    conn = FakeHTTPSConnection(
        [_json_response(200, {"meta": {"found": 0}, "results": []})]
    )
    client = OpenAQClient(
        api_key="key",
        host="api.openaq.org",
        timeout_seconds=10.0,
        connection_factory=lambda _h, _t: conn,
    )
    with pytest.raises(OpenAQError, match="No results found"):
        client.get_location("999999")


def test_openaq_network_error_closes_connection_and_never_leaks_key(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Network OSError/HTTPException closes socket and omits API key from logs/errors."""
    secret = "super-secret-openaq-token"
    conn = FakeHTTPSConnection([http.client.RemoteDisconnected("peer closed")])
    client = OpenAQClient(
        api_key=secret,
        host="api.openaq.org",
        timeout_seconds=10.0,
        connection_factory=lambda _h, _t: conn,
    )

    with caplog.at_level(logging.DEBUG):
        with pytest.raises(OpenAQError) as exc_info:
            client.get_location("235220")

    assert conn.closed is True
    assert secret not in str(exc_info.value)
    assert secret not in caplog.text


def test_openaq_malformed_json_and_validation_errors() -> None:
    """Malformed JSON raises OpenAQAPIError; invalid arguments raise ValueError."""
    conn = FakeHTTPSConnection([FakeHTTPResponse(200, b"<html>bad gateway</html>")])
    client = OpenAQClient(
        api_key="key",
        host="api.openaq.org",
        timeout_seconds=10.0,
        connection_factory=lambda _h, _t: conn,
    )
    with pytest.raises(OpenAQAPIError) as exc_info:
        client.get_location("235220")
    assert exc_info.value.status_code == 200

    with pytest.raises(ValueError):
        OpenAQClient("", "api.openaq.org", 10.0)
    with pytest.raises(ValueError):
        OpenAQClient("key", "", 10.0)
    with pytest.raises(ValueError):
        OpenAQClient("key", "api.openaq.org", 0.0)
    with pytest.raises(ValueError):
        client.get_location("")
    with pytest.raises(ValueError):
        client.get_sensor_measurements("", page=1, limit=100)
    with pytest.raises(ValueError):
        client.get_sensor_measurements("1", page=0, limit=100)
    with pytest.raises(ValueError):
        client.get_sensor_measurements("1", page=1, limit=0)
