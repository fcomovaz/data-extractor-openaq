"""Unit and integration tests for Stage 5 Open-Meteo weather enrichment."""

from __future__ import annotations

import csv
import logging
from collections.abc import Sequence
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import pytest
from conftest import write_test_project

from air_data.config import load_config
from air_data.models import StationDateSpan, WeatherSeries
from air_data.state import CheckpointManager
from air_data.weather import (
    chunk_date_range,
    compute_station_date_span,
    enrich_with_weather,
    group_rows_by_station,
    merge_weather_into_station_rows,
)


class _RecordingWeatherClient:
    """Fake WeatherClientProtocol recording queries and returning scripted series."""

    def __init__(
        self,
        *,
        records_by_hour: dict[str, dict[str, float | None]],
        units: dict[str, str],
        fail_on_call_index: int | None = None,
    ) -> None:
        self.records_by_hour = records_by_hour
        self.units = units
        self.fail_on_call_index = fail_on_call_index
        self.calls: list[dict[str, Any]] = []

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
        call_index = len(self.calls)
        self.calls.append(
            {
                "latitude": latitude,
                "longitude": longitude,
                "start_date": start_date,
                "end_date": end_date,
                "hourly_variables": list(hourly_variables),
                "timezone": timezone,
                "wind_speed_unit": wind_speed_unit,
            }
        )
        if self.fail_on_call_index is not None and call_index == self.fail_on_call_index:
            raise OSError("Simulated transient Open-Meteo failure")

        filtered_records: dict[str, dict[str, float | None]] = {}
        for hour_key, values in self.records_by_hour.items():
            hour_date = date.fromisoformat(hour_key[:10])
            if start_date <= hour_date <= end_date:
                filtered_records[hour_key] = {
                    var: values[var] for var in hourly_variables if var in values
                }

        return WeatherSeries(
            records_by_hour=filtered_records,
            units={var: self.units[var] for var in hourly_variables if var in self.units},
        )


def _write_collapsed_csv(
    path: Path,
    fieldnames: Sequence[str],
    rows: Sequence[dict[str, str]],
    *,
    encoding: str = "utf-8-sig",
) -> None:
    """Write a Stage 4 collapsed CSV fixture."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, mode="w", encoding=encoding, newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def test_chunk_date_range_splits_multi_year_spans_without_gaps_or_overlap() -> None:
    """Verify multi-year spans split into inclusive contiguous chunks within chunk_days."""
    start = date(2022, 1, 1)
    end = date(2024, 6, 15)
    chunks = chunk_date_range(start, end, chunk_days=365)

    assert chunks == [
        (date(2022, 1, 1), date(2022, 12, 31)),
        (date(2023, 1, 1), date(2023, 12, 31)),
        (date(2024, 1, 1), date(2024, 6, 15)),
    ]

    # Leap-year 366-day span with chunk_days=365 splits cleanly into 365 + 1 days.
    leap_chunks = chunk_date_range(date(2024, 1, 1), date(2024, 12, 31), chunk_days=365)
    assert leap_chunks == [
        (date(2024, 1, 1), date(2024, 12, 30)),
        (date(2024, 12, 31), date(2024, 12, 31)),
    ]

    # Single-day span and chunk_days=1 boundary cases.
    assert chunk_date_range(date(2024, 3, 5), date(2024, 3, 5), chunk_days=365) == [
        (date(2024, 3, 5), date(2024, 3, 5))
    ]
    daily_chunks = chunk_date_range(date(2024, 1, 1), date(2024, 1, 3), chunk_days=1)
    assert daily_chunks == [
        (date(2024, 1, 1), date(2024, 1, 1)),
        (date(2024, 1, 2), date(2024, 1, 2)),
        (date(2024, 1, 3), date(2024, 1, 3)),
    ]

    for idx, (c_start, c_end) in enumerate(chunks):
        assert c_start <= c_end
        assert (c_end - c_start).days + 1 <= 365
        if idx > 0:
            assert chunks[idx - 1][1] + timedelta(days=1) == c_start


@pytest.mark.parametrize(
    ("start", "end", "chunk_days"),
    [
        (date(2024, 1, 1), date(2024, 1, 5), 0),
        (date(2024, 1, 1), date(2024, 1, 5), -3),
        (date(2024, 1, 6), date(2024, 1, 5), 30),
    ],
)
def test_chunk_date_range_validates_inputs(
    start: date, end: date, chunk_days: int
) -> None:
    """Reject non-positive chunk_days or inverted date spans."""
    with pytest.raises(ValueError):
        chunk_date_range(start, end, chunk_days=chunk_days)


def test_group_rows_by_station_orders_stations_deterministically() -> None:
    """Group rows by sorted station_id while preserving per-station order and isolation."""
    original_rows = [
        {"station_id": "30", "sensor_timestamp": "2024-01-01T01:00:00"},
        {"station_id": "10", "sensor_timestamp": "2024-01-01T00:00:00"},
        {"station_id": "20", "sensor_timestamp": "2024-01-01T00:00:00"},
        {"station_id": "10", "sensor_timestamp": "2024-01-01T02:00:00"},
    ]
    grouped = group_rows_by_station(original_rows)

    assert list(grouped.keys()) == ["10", "20", "30"]
    assert [row["sensor_timestamp"] for row in grouped["10"]] == [
        "2024-01-01T00:00:00",
        "2024-01-01T02:00:00",
    ]

    grouped["10"][0]["sensor_timestamp"] = "mutated"
    assert original_rows[1]["sensor_timestamp"] == "2024-01-01T00:00:00"
    assert group_rows_by_station([]) == {}

    with pytest.raises(ValueError, match="station_id"):
        group_rows_by_station([{"sensor_timestamp": "2024-01-01T00:00:00"}])


def test_compute_station_date_span_parses_coordinates_and_utc_date_bounds() -> None:
    """Parse valid WGS84 coordinates and inclusive UTC start/end dates."""
    rows = [
        {
            "station_id": "235220",
            "station_latitude": "20.6197",
            "station_longitude": "-100.4058",
            "sensor_timestamp": "2024-01-02T01:00:00+02:00",  # 2024-01-01T23:00:00 UTC
        },
        {
            "station_id": "235220",
            "station_latitude": "20.6197",
            "station_longitude": "-100.4058",
            "sensor_timestamp": "2024-02-15T18:00:00Z",
        },
    ]
    span = compute_station_date_span("235220", rows)

    assert span == StationDateSpan(
        station_id="235220",
        latitude=20.6197,
        longitude=-100.4058,
        start_date=date(2024, 1, 1),
        end_date=date(2024, 2, 15),
    )


@pytest.mark.parametrize(
    ("latitude", "longitude"),
    [
        ("", "-100.4"),
        ("20.6", ""),
        ("not-a-float", "-100.4"),
        ("20.6", "bad-lon"),
        ("nan", "-100.4"),
        ("inf", "-100.4"),
        ("20.6", "-inf"),
        ("90.1", "-100.4"),
        ("-90.1", "-100.4"),
        ("20.6", "180.1"),
        ("20.6", "-180.1"),
    ],
)
def test_compute_station_date_span_returns_none_for_invalid_coordinates(
    latitude: str,
    longitude: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Log a warning and return None for missing, non-numeric, or out-of-range coordinates."""
    rows = [
        {
            "station_id": "999",
            "station_latitude": latitude,
            "station_longitude": longitude,
            "sensor_timestamp": "2024-01-01T00:00:00",
        }
    ]
    with caplog.at_level(logging.WARNING):
        result = compute_station_date_span("999", rows)

    assert result is None
    assert any(record.levelno == logging.WARNING for record in caplog.records)


def test_compute_station_date_span_returns_none_for_invalid_timestamps_or_empty_rows(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Log a warning and return None when rows are empty or all timestamps fail parsing."""
    with caplog.at_level(logging.WARNING):
        assert compute_station_date_span("1", []) is None
        assert (
            compute_station_date_span(
                "1",
                [
                    {
                        "station_id": "1",
                        "station_latitude": "20.6",
                        "station_longitude": "-100.4",
                        "sensor_timestamp": "invalid-ts",
                    }
                ],
            )
            is None
        )

    assert len([r for r in caplog.records if r.levelno == logging.WARNING]) >= 2


def test_merge_weather_maps_nulls_and_missing_hours_to_empty_strings() -> None:
    """Left-join hourly weather onto station rows, mapping None/missing to '' while keeping 0.0."""
    rows = [
        {
            "station_id": "1",
            "sensor_timestamp": "2024-01-01T00:30:00Z",
            "pm25_ug_m3": "12.5",
        },
        {
            "station_id": "1",
            "sensor_timestamp": "2024-01-01T01:00:00",
            "pm25_ug_m3": "15.0",
        },
        {
            "station_id": "1",
            "sensor_timestamp": "bad-timestamp",
            "pm25_ug_m3": "10.0",
        },
    ]
    weather_by_hour: dict[str, dict[str, float | None]] = {
        "2024-01-01T00:00:00": {
            "temperature_2m": 0.0,
            "precipitation": None,
        }
        # 2024-01-01T01:00:00 absent (e.g., ERA5 lag)
    }
    hourly_vars = ["temperature_2m", "precipitation", "cloud_cover"]

    merged = merge_weather_into_station_rows(rows, weather_by_hour, hourly_vars)

    assert merged == [
        {
            "station_id": "1",
            "sensor_timestamp": "2024-01-01T00:30:00Z",
            "pm25_ug_m3": "12.5",
            "temperature_2m": "0.0",
            "precipitation": "",
            "cloud_cover": "",
        },
        {
            "station_id": "1",
            "sensor_timestamp": "2024-01-01T01:00:00",
            "pm25_ug_m3": "15.0",
            "temperature_2m": "",
            "precipitation": "",
            "cloud_cover": "",
        },
        {
            "station_id": "1",
            "sensor_timestamp": "bad-timestamp",
            "pm25_ug_m3": "10.0",
            "temperature_2m": "",
            "precipitation": "",
            "cloud_cover": "",
        },
    ]
    # Original rows remain unmutated.
    assert "temperature_2m" not in rows[0]


def test_enrich_with_weather_raises_when_collapsed_csv_missing(tmp_path: Path) -> None:
    """Fail fast with FileNotFoundError pointing to Stage 4 when collapsed CSV is absent."""
    _, config_path = write_test_project(tmp_path)
    config = load_config(config_path)
    checkpoint = CheckpointManager(config.paths.checkpoint_file)
    client = _RecordingWeatherClient(records_by_hour={}, units={})

    with pytest.raises(FileNotFoundError, match="Stage 4|collapse"):
        enrich_with_weather(config, checkpoint, client, sleep_fn=lambda _: None)


def test_enrich_with_weather_chunks_queries_resumes_checkpoint_and_preserves_collapsed_csv(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify chunking, invalid-coord handling, atomic station checkpoint resume, BOM safety, and collapsed CSV immutability."""
    _, config_path = write_test_project(
        tmp_path,
        overrides={
            "weather": {
                "chunk_days": 10,
                "request_delay_seconds": 0.25,
                "hourly_variables": ["temperature_2m", "precipitation"],
            }
        },
    )
    config = load_config(config_path)

    collapsed_fieldnames = [
        "station_id",
        "station_name",
        "station_longitude",
        "station_latitude",
        "sensor_timestamp",
        "o3_ug_m3",
    ]
    collapsed_rows = [
        {
            "station_id": "101",
            "station_name": "Félix Osores",
            "station_longitude": "-100.4058",
            "station_latitude": "20.6197",
            "sensor_timestamp": "2024-01-01T00:00:00",
            "o3_ug_m3": "45.1234",
        },
        {
            "station_id": "101",
            "station_name": "Félix Osores",
            "station_longitude": "-100.4058",
            "station_latitude": "20.6197",
            "sensor_timestamp": "2024-01-25T12:00:00",
            "o3_ug_m3": "52.0",
        },
        {
            "station_id": "102",
            "station_name": "Estación Inválida",
            "station_longitude": "-100.4",
            "station_latitude": "999.0",
            "sensor_timestamp": "2024-01-05T06:00:00",
            "o3_ug_m3": "18.5",
        },
        {
            "station_id": "103",
            "station_name": "Epigmenio González",
            "station_longitude": "-100.3881",
            "station_latitude": "20.5931",
            "sensor_timestamp": "2024-02-01T08:00:00",
            "o3_ug_m3": "33.3",
        },
        {
            "station_id": "103",
            "station_name": "Epigmenio González",
            "station_longitude": "-100.3881",
            "station_latitude": "20.5931",
            "sensor_timestamp": "2024-02-01T09:00:00",
            "o3_ug_m3": "36.7",
        },
    ]
    _write_collapsed_csv(
        config.paths.sensor_values_collapsed_file,
        collapsed_fieldnames,
        collapsed_rows,
        encoding=config.transform.csv_encoding,
    )
    collapsed_bytes_before = config.paths.sensor_values_collapsed_file.read_bytes()

    scripted_records: dict[str, dict[str, float | None]] = {
        "2024-01-01T00:00:00": {"temperature_2m": 14.2, "precipitation": 0.0},
        "2024-01-25T12:00:00": {"temperature_2m": 22.8, "precipitation": 1.5},
        "2024-02-01T08:00:00": {"temperature_2m": 16.0, "precipitation": None},
        # 2024-02-01T09:00:00 omitted to simulate ERA5 lag
    }
    scripted_units = {"temperature_2m": "°C", "precipitation": "mm"}

    # Phase 1: Succeed for station 101 (3 chunks: 1-10, 11-20, 21-25) and skip 102,
    # then fail on the first call for station 103 (call_index == 3).
    checkpoint_run1 = CheckpointManager(config.paths.checkpoint_file)
    failing_client = _RecordingWeatherClient(
        records_by_hour=scripted_records,
        units=scripted_units,
        fail_on_call_index=3,
    )
    sleeps_run1: list[float] = []

    with caplog.at_level(logging.WARNING):
        with pytest.raises(OSError, match="Simulated transient Open-Meteo failure"):
            enrich_with_weather(
                config,
                checkpoint_run1,
                failing_client,
                sleep_fn=sleeps_run1.append,
            )

    assert len(failing_client.calls) == 4
    assert [
        (call["start_date"], call["end_date"]) for call in failing_client.calls[:3]
    ] == [
        (date(2024, 1, 1), date(2024, 1, 10)),
        (date(2024, 1, 11), date(2024, 1, 20)),
        (date(2024, 1, 21), date(2024, 1, 25)),
    ]
    assert sleeps_run1 == [0.25, 0.25, 0.25]
    assert any("102" in rec.message for rec in caplog.records if rec.levelno == logging.WARNING)

    # Checkpoint must sit at index 2 (station 103), with 101 & 102 persisted.
    reloaded_checkpoint = CheckpointManager(config.paths.checkpoint_file)
    assert reloaded_checkpoint.state.weather_station_idx == 2

    # Phase 2: Resume from checkpoint without duplicating 101 or 102 or re-adding BOM.
    resuming_client = _RecordingWeatherClient(
        records_by_hour=scripted_records,
        units=scripted_units,
    )
    sleeps_run2: list[float] = []
    observed_units = enrich_with_weather(
        config,
        reloaded_checkpoint,
        resuming_client,
        sleep_fn=sleeps_run2.append,
    )

    assert observed_units == {"temperature_2m": "°C", "precipitation": "mm"}
    assert len(resuming_client.calls) == 1
    assert resuming_client.calls[0]["start_date"] == date(2024, 2, 1)
    assert resuming_client.calls[0]["end_date"] == date(2024, 2, 1)
    assert sleeps_run2 == []
    assert CheckpointManager(config.paths.checkpoint_file).state.weather_station_idx == 3

    # Verify single leading BOM, zero mid-file BOMs, and UTF-8 Spanish accents.
    enriched_bytes = config.paths.sensor_values_enriched_file.read_bytes()
    assert enriched_bytes.startswith(b"\xef\xbb\xbf")
    assert "\ufeff" not in enriched_bytes.decode("utf-8-sig")

    with open(
        config.paths.sensor_values_enriched_file,
        mode="r",
        encoding=config.transform.csv_encoding,
        newline="",
    ) as handle:
        reader = csv.DictReader(handle)
        assert reader.fieldnames == [
            "station_id",
            "station_name",
            "station_longitude",
            "station_latitude",
            "sensor_timestamp",
            "o3_ug_m3",
            "temperature_2m",
            "precipitation",
        ]
        enriched_rows = list(reader)

    assert len(enriched_rows) == 5
    assert [row["station_id"] for row in enriched_rows] == [
        "101",
        "101",
        "102",
        "103",
        "103",
    ]
    assert enriched_rows[0]["station_name"] == "Félix Osores"
    assert enriched_rows[0]["temperature_2m"] == "14.2"
    assert enriched_rows[0]["precipitation"] == "0.0"
    assert enriched_rows[1]["temperature_2m"] == "22.8"
    assert enriched_rows[1]["precipitation"] == "1.5"
    assert enriched_rows[2]["temperature_2m"] == ""
    assert enriched_rows[2]["precipitation"] == ""
    assert enriched_rows[3]["station_name"] == "Epigmenio González"
    assert enriched_rows[3]["temperature_2m"] == "16.0"
    assert enriched_rows[3]["precipitation"] == ""
    assert enriched_rows[4]["temperature_2m"] == ""
    assert enriched_rows[4]["precipitation"] == ""

    # Collapsed CSV remains completely untouched.
    assert config.paths.sensor_values_collapsed_file.read_bytes() == collapsed_bytes_before


def test_enrich_with_weather_handles_empty_collapsed_csv_with_header_only(
    tmp_path: Path,
) -> None:
    """Write enriched header and return empty units dict when collapsed CSV has zero data rows."""
    _, config_path = write_test_project(tmp_path)
    config = load_config(config_path)
    checkpoint = CheckpointManager(config.paths.checkpoint_file)
    client = _RecordingWeatherClient(records_by_hour={}, units={"temperature_2m": "°C"})

    fieldnames = [
        "station_id",
        "station_name",
        "station_longitude",
        "station_latitude",
        "sensor_timestamp",
    ]
    _write_collapsed_csv(
        config.paths.sensor_values_collapsed_file,
        fieldnames,
        [],
        encoding=config.transform.csv_encoding,
    )

    units = enrich_with_weather(config, checkpoint, client, sleep_fn=lambda _: None)

    assert units == {}
    assert client.calls == []
    with open(
        config.paths.sensor_values_enriched_file,
        mode="r",
        encoding=config.transform.csv_encoding,
        newline="",
    ) as handle:
        reader = csv.DictReader(handle)
        assert reader.fieldnames == [*fieldnames, *config.weather.hourly_variables]
        assert list(reader) == []


def test_enrich_with_weather_validates_collapsed_schema_and_completed_resume(
    tmp_path: Path,
) -> None:
    """Reject missing/colliding collapsed CSV columns and handle completed checkpoints cleanly."""
    _, config_path = write_test_project(
        tmp_path,
        overrides={
            "transform": {"csv_encoding": "utf-8"},
            "weather": {
                "hourly_variables": ["temperature_2m"],
                "request_delay_seconds": 0.0,
            },
        },
    )
    config = load_config(config_path)
    checkpoint = CheckpointManager(config.paths.checkpoint_file)
    client = _RecordingWeatherClient(
        records_by_hour={"2024-01-01T00:00:00": {"temperature_2m": 18.5}},
        units={"temperature_2m": "°C"},
    )

    # Missing required column raises ValueError.
    _write_collapsed_csv(
        config.paths.sensor_values_collapsed_file,
        ["station_id", "sensor_timestamp"],
        [{"station_id": "1", "sensor_timestamp": "2024-01-01T00:00:00"}],
        encoding=config.transform.csv_encoding,
    )
    with pytest.raises(ValueError, match="missing required column"):
        enrich_with_weather(config, checkpoint, client, sleep_fn=lambda _: None)

    # Colliding weather variable column raises ValueError.
    _write_collapsed_csv(
        config.paths.sensor_values_collapsed_file,
        [
            "station_id",
            "station_latitude",
            "station_longitude",
            "sensor_timestamp",
            "temperature_2m",
        ],
        [
            {
                "station_id": "1",
                "station_latitude": "20.5",
                "station_longitude": "-100.3",
                "sensor_timestamp": "2024-01-01T00:00:00",
                "temperature_2m": "10.0",
            }
        ],
        encoding=config.transform.csv_encoding,
    )
    with pytest.raises(ValueError, match="already contains"):
        enrich_with_weather(config, checkpoint, client, sleep_fn=lambda _: None)

    # Valid collapsed CSV with non-BOM utf-8 and completed checkpoint resume.
    _write_collapsed_csv(
        config.paths.sensor_values_collapsed_file,
        [
            "station_id",
            "station_latitude",
            "station_longitude",
            "sensor_timestamp",
        ],
        [
            {
                "station_id": "1",
                "station_latitude": "20.5",
                "station_longitude": "-100.3",
                "sensor_timestamp": "2024-01-01T00:00:00",
            }
        ],
        encoding=config.transform.csv_encoding,
    )
    units_first = enrich_with_weather(config, checkpoint, client, sleep_fn=lambda _: None)
    assert units_first == {"temperature_2m": "°C"}
    assert checkpoint.state.weather_station_idx == 1
    assert not config.paths.sensor_values_enriched_file.read_bytes().startswith(b"\xef\xbb\xbf")

    # Re-running when checkpoint is already at end makes zero HTTP calls and preserves file.
    enriched_before = config.paths.sensor_values_enriched_file.read_bytes()
    units_second = enrich_with_weather(config, checkpoint, client, sleep_fn=lambda _: None)
    assert units_second == {}
    assert len(client.calls) == 1
    assert config.paths.sensor_values_enriched_file.read_bytes() == enriched_before
