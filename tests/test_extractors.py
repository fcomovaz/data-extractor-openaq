"""Unit tests for Stage 1 and Stage 2 OpenAQ extractors."""

from __future__ import annotations

import csv
from pathlib import Path
from typing import Any

import pytest

from air_data.config import PipelineConfig, load_config
from air_data.extractors import (
    SENSOR_LIST_COLUMNS,
    SENSOR_VALUES_COLUMNS,
    estimate_station_minutes,
    extract_coordinates,
    extract_sensor_list,
    extract_sensor_values,
)
from air_data.state import CheckpointManager
from tests.conftest import write_test_project


class FakeOpenAQError(RuntimeError):
    """Simulated OpenAQ API failure for offline extractor tests."""


class FakeOpenAQClient:
    """In-memory fake implementing ``OpenAQClientProtocol``."""

    def __init__(
        self,
        *,
        locations: dict[str, dict[str, Any]] | None = None,
        measurements: dict[tuple[str, int], tuple[dict[str, Any], list[dict[str, Any]]]]
        | None = None,
        location_errors: dict[str, Exception] | None = None,
        measurement_errors: dict[tuple[str, int], Exception] | None = None,
    ) -> None:
        self.locations = locations or {}
        self.measurements = measurements or {}
        self.location_errors = location_errors or {}
        self.measurement_errors = measurement_errors or {}
        self.location_calls: list[str] = []
        self.measurement_calls: list[tuple[str, int, int, str | None, str | None]] = []

    def get_location(self, location_id: str) -> dict[str, Any]:
        self.location_calls.append(location_id)
        if location_id in self.location_errors:
            raise self.location_errors[location_id]
        return self.locations[location_id]

    def get_sensor_measurements(
        self,
        sensor_id: str,
        *,
        page: int,
        limit: int,
        datetime_from: str | None = None,
        datetime_to: str | None = None,
    ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        self.measurement_calls.append(
            (sensor_id, page, limit, datetime_from, datetime_to)
        )
        if (sensor_id, page) in self.measurement_errors:
            raise self.measurement_errors[(sensor_id, page)]
        return self.measurements.get((sensor_id, page), ({"found": 0}, []))


def _build_config(tmp_path: Path, overrides: dict[str, Any] | None = None) -> PipelineConfig:
    _, cfg_path = write_test_project(tmp_path, overrides=overrides)
    return load_config(cfg_path, project_root=tmp_path)


def test_extract_coordinates_prefers_coordinates_and_falls_back_to_bounds() -> None:
    payload_with_coords = {
        "coordinates": {"longitude": -100.3899, "latitude": 20.5888},
        "bounds": [-101.0, 21.0, -99.0, 22.0],
    }
    assert extract_coordinates(payload_with_coords) == (-100.3899, 20.5888)

    payload_with_bounds_only = {"bounds": [-100.41, 20.62, -100.40, 20.63]}
    assert extract_coordinates(payload_with_bounds_only) == (-100.41, 20.62)

    payload_with_zero_coords = {"coordinates": {"longitude": 0.0, "latitude": 0.0}}
    assert extract_coordinates(payload_with_zero_coords) == (0.0, 0.0)

    assert extract_coordinates({}) == ("", "")
    assert extract_coordinates({"coordinates": None, "bounds": []}) == ("", "")


def test_estimate_station_minutes_uses_injected_limits_and_date_filters() -> None:
    payload = {
        "name": "Félix Osores",
        "datetimeFirst": {"utc": "2024-01-01T00:00:00Z"},
        "datetimeLast": {"utc": "2024-01-11T00:00:00Z"},
    }
    # 240 hours / 120 page_limit = 2.0 pages; 2.0 * 3.0s / 60 = 0.1 minutes.
    minutes = estimate_station_minutes(
        payload,
        request_delay_seconds=3.0,
        page_limit=120,
    )
    assert minutes == pytest.approx(0.1)

    # Filtering to last 5 days (120 hours) -> 1.0 page -> 0.05 minutes.
    filtered_minutes = estimate_station_minutes(
        payload,
        request_delay_seconds=3.0,
        page_limit=120,
        datetime_from="2024-01-06T00:00:00Z",
        datetime_to="2024-01-11T00:00:00Z",
    )
    assert filtered_minutes == pytest.approx(0.05)

    assert (
        estimate_station_minutes({}, request_delay_seconds=3.0, page_limit=120)
        == 0.0
    )

    with pytest.raises(ValueError):
        estimate_station_minutes(payload, request_delay_seconds=1.0, page_limit=0)
    with pytest.raises(ValueError):
        estimate_station_minutes(payload, request_delay_seconds=-1.0, page_limit=100)


def test_extract_sensor_list_calls_get_location_once_per_station(
    tmp_path: Path,
) -> None:
    config = _build_config(
        tmp_path,
        overrides={"openaq": {"request_delay_seconds": 1.5, "page_limit": 100}},
    )
    checkpoint = CheckpointManager(config.paths.checkpoint_file)
    client = FakeOpenAQClient(
        locations={
            "235220": {
                "name": "Félix Osores",
                "locality": "Querétaro",
                "coordinates": {"longitude": -100.44, "latitude": 20.65},
                "datetimeFirst": {"utc": "2024-01-01T00:00:00Z"},
                "datetimeLast": {"utc": "2024-01-05T04:00:00Z"},
                "sensors": [
                    {"id": 101, "parameter": {"name": "o3", "units": "µg/m³"}},
                    {"id": 102, "parameter": {"name": "co", "units": "ppm"}},
                ],
            },
            "235234": {
                "name": "Epigmenio González",
                "locality": "Querétaro",
                "bounds": [-100.41, 20.62],
                "datetimeFirst": {"utc": "2024-01-01T00:00:00Z"},
                "datetimeLast": {"utc": "2024-01-05T04:00:00Z"},
                "sensors": [
                    {"id": 201, "parameter": {"name": "pm25", "units": "µg/m³"}},
                ],
            },
        }
    )
    sleeps: list[float] = []

    est_minutes = extract_sensor_list(
        config,
        checkpoint,
        client,
        ["235220", "235234"],
        sleep_fn=sleeps.append,
    )

    assert client.location_calls == ["235220", "235234"]
    assert est_minutes > 0.0
    assert checkpoint.state.station_idx == 2
    assert sleeps == [1.5, 1.5]

    raw_bytes = config.paths.sensor_list_file.read_bytes()
    assert raw_bytes.startswith(b"\xef\xbb\xbf")
    assert raw_bytes.count(b"\xef\xbb\xbf") == 1

    with open(
        config.paths.sensor_list_file,
        "r",
        newline="",
        encoding=config.transform.csv_encoding,
    ) as handle:
        reader = csv.DictReader(handle)
        assert tuple(reader.fieldnames or ()) == SENSOR_LIST_COLUMNS
        rows = list(reader)

    assert len(rows) == 3
    assert rows[0]["station_name"] == "Félix Osores"
    assert rows[0]["sensor_unit"] == "µg/m³"
    assert rows[0]["station_longitude"] == "-100.44"
    assert rows[2]["station_name"] == "Epigmenio González"
    assert rows[2]["station_latitude"] == "20.62"


def test_extract_sensor_list_resumes_from_checkpoint_without_truncating(
    tmp_path: Path,
) -> None:
    config = _build_config(
        tmp_path,
        overrides={"openaq": {"request_delay_seconds": 0.0}},
    )
    config.paths.sensor_list_file.parent.mkdir(parents=True, exist_ok=True)
    with open(
        config.paths.sensor_list_file,
        "w",
        newline="",
        encoding=config.transform.csv_encoding,
    ) as handle:
        writer = csv.writer(handle)
        writer.writerow(SENSOR_LIST_COLUMNS)
        writer.writerow(["235220", "Félix Osores", "-100.44", "20.65", "101", "o3", "µg/m³"])

    checkpoint = CheckpointManager(config.paths.checkpoint_file)
    checkpoint.update_station(1)

    client = FakeOpenAQClient(
        locations={
            "235234": {
                "name": "Epigmenio González",
                "coordinates": {"longitude": -100.41, "latitude": 20.62},
                "sensors": [
                    {"id": 201, "parameter": {"name": "pm25", "units": "µg/m³"}},
                ],
            }
        }
    )

    extract_sensor_list(
        config,
        checkpoint,
        client,
        ["235220", "235234"],
        sleep_fn=lambda _: None,
    )

    assert client.location_calls == ["235234"]
    assert checkpoint.state.station_idx == 2
    assert config.paths.sensor_list_file.read_bytes().count(b"\xef\xbb\xbf") == 1

    with open(
        config.paths.sensor_list_file,
        "r",
        newline="",
        encoding=config.transform.csv_encoding,
    ) as handle:
        rows = list(csv.DictReader(handle))

    assert [r["station_id"] for r in rows] == ["235220", "235234"]
    assert [r["station_name"] for r in rows] == ["Félix Osores", "Epigmenio González"]


def test_extract_sensor_list_propagates_api_error_without_advancing_checkpoint(
    tmp_path: Path,
) -> None:
    config = _build_config(
        tmp_path,
        overrides={"openaq": {"request_delay_seconds": 0.0}},
    )
    checkpoint = CheckpointManager(config.paths.checkpoint_file)
    client = FakeOpenAQClient(
        locations={
            "235220": {
                "name": "Félix Osores",
                "coordinates": {"longitude": -100.44, "latitude": 20.65},
                "sensors": [{"id": 101, "parameter": {"name": "o3", "units": "ppm"}}],
            }
        },
        location_errors={"235234": FakeOpenAQError("HTTP 503")},
    )

    with pytest.raises(FakeOpenAQError, match="HTTP 503"):
        extract_sensor_list(
            config,
            checkpoint,
            client,
            ["235220", "235234"],
            sleep_fn=lambda _: None,
        )

    assert checkpoint.state.station_idx == 1
    reloaded = CheckpointManager(config.paths.checkpoint_file)
    assert reloaded.state.station_idx == 1


def test_extract_sensor_values_resumes_sensor_zero_page_two_without_truncating(
    tmp_path: Path,
) -> None:
    config = _build_config(
        tmp_path,
        overrides={"openaq": {"request_delay_seconds": 0.0, "page_limit": 2}},
    )
    config.paths.sensor_list_file.parent.mkdir(parents=True, exist_ok=True)
    with open(
        config.paths.sensor_list_file,
        "w",
        newline="",
        encoding=config.transform.csv_encoding,
    ) as handle:
        writer = csv.writer(handle)
        writer.writerow(SENSOR_LIST_COLUMNS)
        writer.writerow(["235220", "Félix Osores", "-100.44", "20.65", "101", "o3", "µg/m³"])
        writer.writerow(["235234", "Epigmenio González", "-100.41", "20.62", "201", "co", "ppm"])

    with open(
        config.paths.sensor_values_file,
        "w",
        newline="",
        encoding=config.transform.csv_encoding,
    ) as handle:
        writer = csv.writer(handle)
        writer.writerow(SENSOR_VALUES_COLUMNS)
        writer.writerow(
            ["235220", "Félix Osores", "-100.44", "20.65", "101", "o3", "µg/m³", "10.5", "2024-01-01T00:00:00"]
        )
        writer.writerow(
            ["235220", "Félix Osores", "-100.44", "20.65", "101", "o3", "µg/m³", "11.5", "2024-01-01T01:00:00"]
        )

    checkpoint = CheckpointManager(config.paths.checkpoint_file)
    checkpoint.update_sensor(0, page_idx=2)

    client = FakeOpenAQClient(
        measurements={
            ("101", 2): (
                {"found": 3},
                [
                    {"value": 12.5, "period": {"datetimeFrom": {"utc": "2024-01-01T02:00:00Z"}}},
                ],
            ),
            ("201", 1): (
                {"found": 1},
                [
                    {"value": 0.8, "period": {"datetimeFrom": {"utc": "2024-01-01T00:00:00Z"}}},
                ],
            ),
        }
    )

    extract_sensor_values(config, checkpoint, client, sleep_fn=lambda _: None)

    assert [(c[0], c[1]) for c in client.measurement_calls] == [("101", 2), ("201", 1)]
    assert checkpoint.state.sensor_idx == 2
    assert checkpoint.state.page_idx == 1
    assert config.paths.sensor_values_file.read_bytes().count(b"\xef\xbb\xbf") == 1

    with open(
        config.paths.sensor_values_file,
        "r",
        newline="",
        encoding=config.transform.csv_encoding,
    ) as handle:
        rows = list(csv.DictReader(handle))

    assert [r["sensor_value"] for r in rows] == ["10.5", "11.5", "12.5", "0.8"]
    assert [r["sensor_timestamp"] for r in rows] == [
        "2024-01-01T00:00:00",
        "2024-01-01T01:00:00",
        "2024-01-01T02:00:00",
        "2024-01-01T00:00:00",
    ]


def test_extract_sensor_values_paginates_past_100_pages_and_stops_on_short_page(
    tmp_path: Path,
) -> None:
    config = _build_config(
        tmp_path,
        overrides={
            "openaq": {
                "request_delay_seconds": 0.0,
                "page_limit": 2,
                "max_pages_per_sensor": 120,
            }
        },
    )
    config.paths.sensor_list_file.parent.mkdir(parents=True, exist_ok=True)
    with open(
        config.paths.sensor_list_file,
        "w",
        newline="",
        encoding=config.transform.csv_encoding,
    ) as handle:
        writer = csv.writer(handle)
        writer.writerow(SENSOR_LIST_COLUMNS)
        writer.writerow(["235220", "Félix Osores", "-100.44", "20.65", "101", "o3", "µg/m³"])

    measurements: dict[tuple[str, int], tuple[dict[str, Any], list[dict[str, Any]]]] = {}
    for page in range(1, 106):
        measurements[("101", page)] = (
            {"found": ">1000"},
            [
                {"value": float(page * 2 - 1), "period": {"datetimeFrom": {"utc": "2024-01-01T00:00:00Z"}}},
                {"value": float(page * 2), "period": {"datetimeFrom": {"utc": "2024-01-01T01:00:00Z"}}},
            ],
        )
    # Page 106 is a short page (1 < page_limit=2) -> must stop cleanly.
    measurements[("101", 106)] = (
        {"found": ">1000"},
        [
            {"value": 211.0, "period": {"datetimeFrom": {"utc": "2024-01-01T02:00:00Z"}}},
        ],
    )

    checkpoint = CheckpointManager(config.paths.checkpoint_file)
    client = FakeOpenAQClient(measurements=measurements)

    extract_sensor_values(config, checkpoint, client, sleep_fn=lambda _: None)

    assert len(client.measurement_calls) == 106
    assert client.measurement_calls[-1][1] == 106
    assert checkpoint.state.sensor_idx == 1
    assert checkpoint.state.page_idx == 1

    with open(
        config.paths.sensor_values_file,
        "r",
        newline="",
        encoding=config.transform.csv_encoding,
    ) as handle:
        rows = list(csv.DictReader(handle))
    assert len(rows) == 211


def test_extract_sensor_values_stops_on_exact_found_empty_page_and_max_pages(
    tmp_path: Path,
) -> None:
    config = _build_config(
        tmp_path,
        overrides={
            "openaq": {
                "request_delay_seconds": 0.0,
                "page_limit": 2,
                "max_pages_per_sensor": 3,
            }
        },
    )
    config.paths.sensor_list_file.parent.mkdir(parents=True, exist_ok=True)
    with open(
        config.paths.sensor_list_file,
        "w",
        newline="",
        encoding=config.transform.csv_encoding,
    ) as handle:
        writer = csv.writer(handle)
        writer.writerow(SENSOR_LIST_COLUMNS)
        writer.writerow(["1", "S1", "0", "0", "s_exact", "co", "ppm"])
        writer.writerow(["1", "S1", "0", "0", "s_empty", "no", "ppm"])
        writer.writerow(["1", "S1", "0", "0", "s_capped", "o3", "ppb"])

    measurements: dict[tuple[str, int], tuple[dict[str, Any], list[dict[str, Any]]]] = {
        # Exact found == page * page_limit (1 * 2 = 2) -> stops after page 1.
        ("s_exact", 1): (
            {"found": 2},
            [
                {"value": 1.0, "period": {"datetimeFrom": {"utc": "2024-01-01T00:00:00Z"}}},
                {"value": 2.0, "period": {"datetimeFrom": {"utc": "2024-01-01T01:00:00Z"}}},
            ],
        ),
        # Empty page on page 1 -> stops immediately.
        ("s_empty", 1): ({"found": 0}, []),
        # Full pages with >1000 found -> stops at max_pages_per_sensor = 3.
        ("s_capped", 1): (
            {"found": ">1000"},
            [
                {"value": 10.0, "period": {"datetimeFrom": {"utc": "2024-01-01T00:00:00Z"}}},
                {"value": 11.0, "period": {"datetimeFrom": {"utc": "2024-01-01T01:00:00Z"}}},
            ],
        ),
        ("s_capped", 2): (
            {"found": ">1000"},
            [
                {"value": 12.0, "period": {"datetimeFrom": {"utc": "2024-01-01T02:00:00Z"}}},
                {"value": 13.0, "period": {"datetimeFrom": {"utc": "2024-01-01T03:00:00Z"}}},
            ],
        ),
        ("s_capped", 3): (
            {"meta": {"found": ">1000"}},
            [
                {"value": 14.0, "period": {"datetimeFrom": {"utc": "2024-01-01T04:00:00Z"}}},
                {"value": 15.0, "period": {"datetimeFrom": {"utc": "2024-01-01T05:00:00Z"}}},
            ],
        ),
        ("s_capped", 4): (
            {"meta": {"found": ">1000"}},
            [
                {"value": 99.0, "period": {"datetimeFrom": {"utc": "2024-01-01T06:00:00Z"}}},
            ],
        ),
    }

    checkpoint = CheckpointManager(config.paths.checkpoint_file)
    client = FakeOpenAQClient(measurements=measurements)

    extract_sensor_values(config, checkpoint, client, sleep_fn=lambda _: None)

    assert [(c[0], c[1]) for c in client.measurement_calls] == [
        ("s_exact", 1),
        ("s_empty", 1),
        ("s_capped", 1),
        ("s_capped", 2),
        ("s_capped", 3),
    ]
    assert checkpoint.state.sensor_idx == 3


def test_extract_sensor_values_reads_bom_csv_via_dictreader(tmp_path: Path) -> None:
    config = _build_config(
        tmp_path,
        overrides={"openaq": {"request_delay_seconds": 0.0, "page_limit": 10}},
    )
    config.paths.sensor_list_file.parent.mkdir(parents=True, exist_ok=True)
    # Write with explicit BOM and reordered columns to prove DictReader header lookup.
    reordered_cols = [
        "station_id",
        "sensor_id",
        "sensor_pollutant",
        "sensor_unit",
        "station_name",
        "station_longitude",
        "station_latitude",
    ]
    with open(
        config.paths.sensor_list_file,
        "w",
        newline="",
        encoding="utf-8-sig",
    ) as handle:
        writer = csv.writer(handle)
        writer.writerow(reordered_cols)
        writer.writerow(["235220", "101", "o3", "µg/m³", "Félix Osores", "-100.44", "20.65"])

    checkpoint = CheckpointManager(config.paths.checkpoint_file)
    client = FakeOpenAQClient(
        measurements={
            ("101", 1): (
                {"meta": {"found": 1}},
                [{"value": 42.0, "period": {"datetimeFrom": {"utc": "2024-05-01T12:30:00Z"}}}],
            )
        }
    )

    extract_sensor_values(config, checkpoint, client, sleep_fn=lambda _: None)

    with open(
        config.paths.sensor_values_file,
        "r",
        newline="",
        encoding="utf-8-sig",
    ) as handle:
        reader = csv.DictReader(handle)
        assert tuple(reader.fieldnames or ()) == SENSOR_VALUES_COLUMNS
        rows = list(reader)

    assert len(rows) == 1
    assert rows[0]["station_id"] == "235220"
    assert rows[0]["station_name"] == "Félix Osores"
    assert rows[0]["sensor_unit"] == "µg/m³"
    assert rows[0]["sensor_value"] == "42.0"
    assert rows[0]["sensor_timestamp"] == "2024-05-01T12:30:00"


def test_extract_sensor_values_preserves_checkpoint_on_api_error(
    tmp_path: Path,
) -> None:
    config = _build_config(
        tmp_path,
        overrides={"openaq": {"request_delay_seconds": 0.0, "page_limit": 2}},
    )
    config.paths.sensor_list_file.parent.mkdir(parents=True, exist_ok=True)
    with open(
        config.paths.sensor_list_file,
        "w",
        newline="",
        encoding=config.transform.csv_encoding,
    ) as handle:
        writer = csv.writer(handle)
        writer.writerow(SENSOR_LIST_COLUMNS)
        writer.writerow(["235220", "Félix Osores", "-100.44", "20.65", "101", "o3", "µg/m³"])

    checkpoint = CheckpointManager(config.paths.checkpoint_file)
    failing_client = FakeOpenAQClient(
        measurements={
            ("101", 1): (
                {"found": ">1000"},
                [
                    {"value": 10.0, "period": {"datetimeFrom": {"utc": "2024-01-01T00:00:00Z"}}},
                    {"value": 20.0, "period": {"datetimeFrom": {"utc": "2024-01-01T01:00:00Z"}}},
                ],
            )
        },
        measurement_errors={("101", 2): FakeOpenAQError("Rate limit exceeded")},
    )

    with pytest.raises(FakeOpenAQError, match="Rate limit exceeded"):
        extract_sensor_values(config, checkpoint, failing_client, sleep_fn=lambda _: None)

    assert checkpoint.state.sensor_idx == 0
    assert checkpoint.state.page_idx == 2

    reloaded = CheckpointManager(config.paths.checkpoint_file)
    assert reloaded.state.sensor_idx == 0
    assert reloaded.state.page_idx == 2

    # Resume with recovered client: must retry page 2 and preserve page 1 rows.
    recovered_client = FakeOpenAQClient(
        measurements={
            ("101", 2): (
                {"meta": {"found": 3}},
                [
                    {"value": 30.0, "period": {"datetimeFrom": {"utc": "2024-01-01T02:00:00Z"}}},
                ],
            )
        }
    )
    extract_sensor_values(config, reloaded, recovered_client, sleep_fn=lambda _: None)

    assert [(c[0], c[1]) for c in recovered_client.measurement_calls] == [("101", 2)]
    assert reloaded.state.sensor_idx == 1
    assert reloaded.state.page_idx == 1

    with open(
        config.paths.sensor_values_file,
        "r",
        newline="",
        encoding=config.transform.csv_encoding,
    ) as handle:
        rows = list(csv.DictReader(handle))

    assert [r["sensor_value"] for r in rows] == ["10.0", "20.0", "30.0"]


def test_extract_sensor_values_raises_when_sensor_list_missing(
    tmp_path: Path,
) -> None:
    config = _build_config(tmp_path)
    checkpoint = CheckpointManager(config.paths.checkpoint_file)
    client = FakeOpenAQClient()

    with pytest.raises(FileNotFoundError):
        extract_sensor_values(config, checkpoint, client, sleep_fn=lambda _: None)


def test_extract_sensor_values_validates_columns_preserves_zero_and_forwards_dates(
    tmp_path: Path,
) -> None:
    config = _build_config(
        tmp_path,
        overrides={"openaq": {"request_delay_seconds": 0.0, "page_limit": 10}},
    )
    config.paths.sensor_list_file.parent.mkdir(parents=True, exist_ok=True)
    with open(
        config.paths.sensor_list_file,
        "w",
        newline="",
        encoding=config.transform.csv_encoding,
    ) as handle:
        writer = csv.writer(handle)
        writer.writerow(["station_id", "sensor_id"])
        writer.writerow(["1", "101"])

    checkpoint = CheckpointManager(config.paths.checkpoint_file)
    with pytest.raises(ValueError, match="missing required columns"):
        extract_sensor_values(
            config, checkpoint, FakeOpenAQClient(), sleep_fn=lambda _: None
        )

    with open(
        config.paths.sensor_list_file,
        "w",
        newline="",
        encoding=config.transform.csv_encoding,
    ) as handle:
        writer = csv.writer(handle)
        writer.writerow(SENSOR_LIST_COLUMNS)
        writer.writerow(["1", "S1", "-100.0", "20.0", "101", "co", "ppm"])

    client = FakeOpenAQClient(
        measurements={
            ("101", 1): (
                {"found": 2},
                [
                    {"value": 0.0, "period": {"datetimeFrom": {"utc": "2024-01-01T00:00:00+00:00"}}},
                    {"value": None, "period": {"datetimeFrom": {"utc": "2024-01-01T01:00:00Z"}}},
                ],
            )
        }
    )
    extract_sensor_values(
        config,
        checkpoint,
        client,
        datetime_from="2024-01-01T00:00:00Z",
        datetime_to="2024-01-02T00:00:00Z",
        sleep_fn=lambda _: None,
    )

    assert client.measurement_calls == [
        ("101", 1, 10, "2024-01-01T00:00:00Z", "2024-01-02T00:00:00Z")
    ]
    with open(
        config.paths.sensor_values_file,
        "r",
        newline="",
        encoding=config.transform.csv_encoding,
    ) as handle:
        rows = list(csv.DictReader(handle))

    assert [r["sensor_value"] for r in rows] == ["0.0", ""]
    assert [r["sensor_timestamp"] for r in rows] == [
        "2024-01-01T00:00:00",
        "2024-01-01T01:00:00",
    ]
