"""Tests for the stdlib Open-Meteo ERA5 archive HTTP client."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date
from typing import Any
from urllib.parse import parse_qs, urlsplit

import pytest

from air_data.models import WeatherClientProtocol, WeatherSeries
from air_data.weather_client import (
    OpenMeteoAPIError,
    OpenMeteoClient,
    OpenMeteoError,
    OpenMeteoRateLimitError,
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


def test_open_meteo_fetch_hourly_normalizes_utc_keys_and_preserves_units_and_nulls() -> None:
    """Hourly timestamps normalize to UTC hour keys while keeping units and nulls."""
    payload = {
        "latitude": 20.59,
        "longitude": -100.39,
        "hourly_units": {
            "time": "iso8601",
            "temperature_2m": "°C",
            "precipitation": "mm",
        },
        "hourly": {
            "time": [
                "2024-06-01T00:00",
                "2024-06-01T01:15",
                "2024-06-01T02:00Z",
            ],
            "temperature_2m": [21, None, 19.5],
            "precipitation": [0.0, 0.4, None],
        },
    }
    conn = FakeHTTPSConnection([_json_response(200, payload)])
    sleeps: list[float] = []
    factory_calls: list[tuple[str, float]] = []

    def connection_factory(host: str, timeout: float) -> FakeHTTPSConnection:
        factory_calls.append((host, timeout))
        return conn

    client = OpenMeteoClient(
        host="archive-api.open-meteo.com",
        api_path="/v1/archive",
        timeout_seconds=15.0,
        max_retries=3,
        retry_backoff_seconds=2.0,
        connection_factory=connection_factory,
        sleep_fn=sleeps.append,
    )

    proto_client: WeatherClientProtocol = client
    with client:
        series = proto_client.fetch_hourly(
            latitude=20.5888,
            longitude=-100.3899,
            start_date=date(2024, 6, 1),
            end_date=date(2024, 6, 1),
            hourly_variables=["temperature_2m", "precipitation"],
            timezone="GMT",
            wind_speed_unit="ms",
        )

    assert conn.closed is True
    assert factory_calls == [("archive-api.open-meteo.com", 15.0)]
    assert sleeps == []
    assert isinstance(series, WeatherSeries)

    method, url, headers = conn.requests[0]
    assert method == "GET"
    assert headers["Accept"] == "application/json"
    parsed = urlsplit(url)
    assert parsed.path == "/v1/archive"
    query = parse_qs(parsed.query)
    assert query == {
        "latitude": ["20.5888"],
        "longitude": ["-100.3899"],
        "start_date": ["2024-06-01"],
        "end_date": ["2024-06-01"],
        "hourly": ["temperature_2m,precipitation"],
        "timezone": ["GMT"],
        "wind_speed_unit": ["ms"],
    }

    assert series.units == {"temperature_2m": "°C", "precipitation": "mm"}
    assert series.records_by_hour == {
        "2024-06-01T00:00:00": {"temperature_2m": 21.0, "precipitation": 0.0},
        "2024-06-01T01:00:00": {"temperature_2m": None, "precipitation": 0.4},
        "2024-06-01T02:00:00": {"temperature_2m": 19.5, "precipitation": None},
    }
    assert isinstance(
        series.records_by_hour["2024-06-01T00:00:00"]["temperature_2m"], float
    )


def test_open_meteo_retries_on_429_and_503_with_exponential_backoff() -> None:
    """Transient HTTP 429 and 5xx errors retry with exponential backoff."""
    success_payload = {
        "hourly_units": {"temperature_2m": "°C"},
        "hourly": {"time": ["2024-01-01T00:00"], "temperature_2m": [12.5]},
    }
    outcomes: list[FakeHTTPResponse | BaseException] = [
        _json_response(429, {"reason": "rate limited"}),
        _json_response(503, {"reason": "backend busy"}),
        _json_response(500, {"reason": "internal error"}),
        _json_response(200, success_payload),
    ]
    conn = FakeHTTPSConnection(outcomes)
    sleeps: list[float] = []

    client = OpenMeteoClient(
        host="archive-api.open-meteo.com",
        api_path="/v1/archive",
        timeout_seconds=10.0,
        max_retries=3,
        retry_backoff_seconds=2.0,
        connection_factory=lambda _h, _t: conn,
        sleep_fn=sleeps.append,
    )

    series = client.fetch_hourly(
        latitude=20.5,
        longitude=-100.4,
        start_date=date(2024, 1, 1),
        end_date=date(2024, 1, 1),
        hourly_variables=["temperature_2m"],
        timezone="GMT",
        wind_speed_unit="ms",
    )

    assert len(conn.requests) == 4
    assert sleeps == [2.0, 4.0, 8.0]
    assert series.records_by_hour == {
        "2024-01-01T00:00:00": {"temperature_2m": 12.5}
    }


def test_open_meteo_raises_rate_limit_error_after_exhausting_retries() -> None:
    """Exhausting retries on HTTP 429 raises OpenMeteoRateLimitError."""
    conn = FakeHTTPSConnection(
        [
            _json_response(429, {"reason": "slow down"}),
            _json_response(429, {"reason": "slow down"}),
            _json_response(429, {"reason": "slow down"}),
        ]
    )
    sleeps: list[float] = []

    client = OpenMeteoClient(
        host="archive-api.open-meteo.com",
        api_path="/v1/archive",
        timeout_seconds=10.0,
        max_retries=2,
        retry_backoff_seconds=1.5,
        connection_factory=lambda _h, _t: conn,
        sleep_fn=sleeps.append,
    )

    with pytest.raises(OpenMeteoRateLimitError) as exc_info:
        client.fetch_hourly(
            latitude=20.5,
            longitude=-100.4,
            start_date=date(2024, 1, 1),
            end_date=date(2024, 1, 1),
            hourly_variables=["temperature_2m"],
            timezone="GMT",
            wind_speed_unit="ms",
        )

    assert isinstance(exc_info.value, OpenMeteoError)
    assert len(conn.requests) == 3
    assert sleeps == [1.5, 3.0]


def test_open_meteo_retries_on_network_oserror_and_raises_after_exhaustion() -> None:
    """Network OSErrors retry up to max_retries then raise OpenMeteoError."""
    success_payload = {
        "hourly_units": {"temperature_2m": "°C"},
        "hourly": {"time": ["2024-01-01T00:00"], "temperature_2m": [10.0]},
    }
    recover_conn = FakeHTTPSConnection(
        [OSError("reset"), OSError("timeout"), _json_response(200, success_payload)]
    )
    sleeps: list[float] = []

    client = OpenMeteoClient(
        host="archive-api.open-meteo.com",
        api_path="/v1/archive",
        timeout_seconds=10.0,
        max_retries=2,
        retry_backoff_seconds=1.0,
        connection_factory=lambda _h, _t: recover_conn,
        sleep_fn=sleeps.append,
    )
    series = client.fetch_hourly(
        latitude=20.5,
        longitude=-100.4,
        start_date=date(2024, 1, 1),
        end_date=date(2024, 1, 1),
        hourly_variables=["temperature_2m"],
        timezone="GMT",
        wind_speed_unit="ms",
    )
    assert sleeps == [1.0, 2.0]
    assert series.records_by_hour["2024-01-01T00:00:00"]["temperature_2m"] == 10.0

    failing_conn = FakeHTTPSConnection([OSError("down"), OSError("down")])
    fail_sleeps: list[float] = []
    failing_client = OpenMeteoClient(
        host="archive-api.open-meteo.com",
        api_path="/v1/archive",
        timeout_seconds=10.0,
        max_retries=1,
        retry_backoff_seconds=0.5,
        connection_factory=lambda _h, _t: failing_conn,
        sleep_fn=fail_sleeps.append,
    )
    with pytest.raises(OpenMeteoError):
        failing_client.fetch_hourly(
            latitude=20.5,
            longitude=-100.4,
            start_date=date(2024, 1, 1),
            end_date=date(2024, 1, 1),
            hourly_variables=["temperature_2m"],
            timezone="GMT",
            wind_speed_unit="ms",
        )
    assert fail_sleeps == [0.5]
    assert failing_conn.closed is True


def test_open_meteo_non_retryable_4xx_and_5xx_exhaustion_raise_api_error() -> None:
    """HTTP 400 fails immediately without retries; 503 raises after max_retries."""
    conn_400 = FakeHTTPSConnection(
        [_json_response(400, {"error": True, "reason": "Invalid variable"})]
    )
    sleeps_400: list[float] = []
    client_400 = OpenMeteoClient(
        host="archive-api.open-meteo.com",
        api_path="/v1/archive",
        timeout_seconds=10.0,
        max_retries=3,
        retry_backoff_seconds=2.0,
        connection_factory=lambda _h, _t: conn_400,
        sleep_fn=sleeps_400.append,
    )
    with pytest.raises(OpenMeteoAPIError) as exc_400:
        client_400.fetch_hourly(
            latitude=20.5,
            longitude=-100.4,
            start_date=date(2024, 1, 1),
            end_date=date(2024, 1, 1),
            hourly_variables=["bad_var"],
            timezone="GMT",
            wind_speed_unit="ms",
        )
    assert exc_400.value.status_code == 400
    assert "Invalid variable" in exc_400.value.message
    assert sleeps_400 == []
    assert len(conn_400.requests) == 1

    conn_503 = FakeHTTPSConnection(
        [
            _json_response(503, {"reason": "unavailable"}),
            _json_response(503, {"reason": "still down"}),
        ]
    )
    sleeps_503: list[float] = []
    client_503 = OpenMeteoClient(
        host="archive-api.open-meteo.com",
        api_path="/v1/archive",
        timeout_seconds=10.0,
        max_retries=1,
        retry_backoff_seconds=1.0,
        connection_factory=lambda _h, _t: conn_503,
        sleep_fn=sleeps_503.append,
    )
    with pytest.raises(OpenMeteoAPIError) as exc_503:
        client_503.fetch_hourly(
            latitude=20.5,
            longitude=-100.4,
            start_date=date(2024, 1, 1),
            end_date=date(2024, 1, 1),
            hourly_variables=["temperature_2m"],
            timezone="GMT",
            wind_speed_unit="ms",
        )
    assert exc_503.value.status_code == 503
    assert sleeps_503 == [1.0]


def test_open_meteo_reuses_connection_and_validates_inputs() -> None:
    """Valid requests reuse the open connection; invalid inputs fail fast."""
    payload = {
        "hourly_units": {"temperature_2m": "°C"},
        "hourly": {"time": ["2024-01-01T00:00"], "temperature_2m": [11.0]},
    }
    conn = FakeHTTPSConnection(
        [_json_response(200, payload), _json_response(200, payload)]
    )
    factory_count = 0

    def counting_factory(_h: str, _t: float) -> FakeHTTPSConnection:
        nonlocal factory_count
        factory_count += 1
        return conn

    with OpenMeteoClient(
        host="archive-api.open-meteo.com",
        api_path="/v1/archive",
        timeout_seconds=10.0,
        max_retries=1,
        retry_backoff_seconds=1.0,
        connection_factory=counting_factory,
        sleep_fn=lambda _s: None,
    ) as client:
        client.fetch_hourly(
            latitude=20.5,
            longitude=-100.4,
            start_date=date(2024, 1, 1),
            end_date=date(2024, 1, 1),
            hourly_variables=["temperature_2m"],
            timezone="GMT",
            wind_speed_unit="ms",
        )
        client.fetch_hourly(
            latitude=20.5,
            longitude=-100.4,
            start_date=date(2024, 1, 2),
            end_date=date(2024, 1, 2),
            hourly_variables=["temperature_2m"],
            timezone="GMT",
            wind_speed_unit="ms",
        )

    assert factory_count == 1
    assert len(conn.requests) == 2

    with pytest.raises(ValueError):
        OpenMeteoClient("", "/v1/archive", 10.0, 1, 1.0)
    with pytest.raises(ValueError):
        OpenMeteoClient("archive-api.open-meteo.com", "/v1/archive", 0.0, 1, 1.0)
    with pytest.raises(ValueError):
        OpenMeteoClient("archive-api.open-meteo.com", "/v1/archive", 10.0, -1, 1.0)

    bad_client = OpenMeteoClient(
        host="archive-api.open-meteo.com",
        api_path="/v1/archive",
        timeout_seconds=10.0,
        max_retries=0,
        retry_backoff_seconds=0.0,
        connection_factory=lambda _h, _t: FakeHTTPSConnection([]),
        sleep_fn=lambda _s: None,
    )
    with pytest.raises(ValueError):
        bad_client.fetch_hourly(
            latitude=95.0,
            longitude=-100.0,
            start_date=date(2024, 1, 1),
            end_date=date(2024, 1, 1),
            hourly_variables=["temperature_2m"],
            timezone="GMT",
            wind_speed_unit="ms",
        )
    with pytest.raises(ValueError):
        bad_client.fetch_hourly(
            latitude=20.0,
            longitude=-100.0,
            start_date=date(2024, 1, 5),
            end_date=date(2024, 1, 1),
            hourly_variables=["temperature_2m"],
            timezone="GMT",
            wind_speed_unit="ms",
        )
    with pytest.raises(ValueError):
        bad_client.fetch_hourly(
            latitude=20.0,
            longitude=-100.0,
            start_date=date(2024, 1, 1),
            end_date=date(2024, 1, 1),
            hourly_variables=[],
            timezone="GMT",
            wind_speed_unit="ms",
        )


def test_open_meteo_malformed_payload_raises_api_error() -> None:
    """Malformed JSON or error flag on HTTP 200 raises OpenMeteoAPIError."""
    bad_json_conn = FakeHTTPSConnection([FakeHTTPResponse(200, b"not-json")])
    client1 = OpenMeteoClient(
        host="archive-api.open-meteo.com",
        api_path="/v1/archive",
        timeout_seconds=10.0,
        max_retries=0,
        retry_backoff_seconds=0.0,
        connection_factory=lambda _h, _t: bad_json_conn,
        sleep_fn=lambda _s: None,
    )
    with pytest.raises(OpenMeteoAPIError):
        client1.fetch_hourly(
            latitude=20.0,
            longitude=-100.0,
            start_date=date(2024, 1, 1),
            end_date=date(2024, 1, 1),
            hourly_variables=["temperature_2m"],
            timezone="GMT",
            wind_speed_unit="ms",
        )

    error_flag_conn = FakeHTTPSConnection(
        [_json_response(200, {"error": True, "reason": "No data"})]
    )
    client2 = OpenMeteoClient(
        host="archive-api.open-meteo.com",
        api_path="/v1/archive",
        timeout_seconds=10.0,
        max_retries=0,
        retry_backoff_seconds=0.0,
        connection_factory=lambda _h, _t: error_flag_conn,
        sleep_fn=lambda _s: None,
    )
    with pytest.raises(OpenMeteoAPIError):
        client2.fetch_hourly(
            latitude=20.0,
            longitude=-100.0,
            start_date=date(2024, 1, 1),
            end_date=date(2024, 1, 1),
            hourly_variables=["temperature_2m"],
            timezone="GMT",
            wind_speed_unit="ms",
        )
