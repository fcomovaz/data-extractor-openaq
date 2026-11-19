"""Unit tests for Stage 3 and Stage 4 unit-safe CSV transformers."""

from __future__ import annotations

import csv
from pathlib import Path

import pytest

from air_data.config import PipelineConfig, load_config
from air_data.transformers import (
    collapse_sensor_values_wide,
    collapse_wide_rows_hourly,
    convert_sensor_values_to_wide,
    make_pollutant_column,
    pivot_sensor_rows_to_wide,
)
from tests.conftest import write_test_project


def _build_config(
    tmp_path: Path, overrides: dict[str, object] | None = None
) -> PipelineConfig:
    _, cfg_path = write_test_project(tmp_path, overrides=overrides)
    return load_config(cfg_path, project_root=tmp_path)


def test_make_pollutant_column_normalizes_unicode_and_unknown_units() -> None:
    assert make_pollutant_column("o3", "µg/m³") == "o3_ug_m3"
    assert make_pollutant_column("o3", "μg/m³") == "o3_ug_m3"
    assert make_pollutant_column("CO", "ppm") == "co_ppm"
    assert make_pollutant_column("CO", "ppb") == "co_ppb"
    assert make_pollutant_column("rh", "%") == "rh_pct"
    assert make_pollutant_column("area", "m²") == "area_m2"
    assert make_pollutant_column("co", "") == "co_unknown"
    assert make_pollutant_column("co", "   ") == "co_unknown"
    assert make_pollutant_column("co", "---") == "co_unknown"
    assert make_pollutant_column("PM 2.5", " µg / m³ ") == "pm_2_5_ug_m3"


def test_pivot_and_collapse_never_mix_ppm_and_ppb_or_ug_m3() -> None:
    long_rows = [
        {
            "station_id": "235220",
            "station_name": "Félix Osores",
            "station_longitude": "-100.44",
            "station_latitude": "20.65",
            "sensor_id": "1",
            "sensor_pollutant": "co",
            "sensor_unit": "ppm",
            "sensor_value": "2.0",
            "sensor_timestamp": "2024-01-15T10:15:00",
        },
        {
            "station_id": "235220",
            "station_name": "Félix Osores",
            "station_longitude": "-100.44",
            "station_latitude": "20.65",
            "sensor_id": "2",
            "sensor_pollutant": "co",
            "sensor_unit": "ppb",
            "sensor_value": "2000.0",
            "sensor_timestamp": "2024-01-15T10:30:00",
        },
        {
            "station_id": "235220",
            "station_name": "Félix Osores",
            "station_longitude": "-100.44",
            "station_latitude": "20.65",
            "sensor_id": "3",
            "sensor_pollutant": "o3",
            "sensor_unit": "µg/m³",
            "sensor_value": "40.0",
            "sensor_timestamp": "2024-01-15T10:10:00",
        },
        {
            "station_id": "235220",
            "station_name": "Félix Osores",
            "station_longitude": "-100.44",
            "station_latitude": "20.65",
            "sensor_id": "4",
            "sensor_pollutant": "o3",
            "sensor_unit": "μg/m³",
            "sensor_value": "60.0",
            "sensor_timestamp": "2024-01-15T10:50:00",
        },
        {
            "station_id": "235220",
            "station_name": "Félix Osores",
            "station_longitude": "-100.44",
            "station_latitude": "20.65",
            "sensor_id": "5",
            "sensor_pollutant": "o3",
            "sensor_unit": "ppm",
            "sensor_value": "0.03",
            "sensor_timestamp": "2024-01-15T10:25:00",
        },
        {
            "station_id": "235220",
            "station_name": "Félix Osores",
            "station_longitude": "-100.44",
            "station_latitude": "20.65",
            "sensor_id": "6",
            "sensor_pollutant": "co",
            "sensor_unit": "",
            "sensor_value": "5.0",
            "sensor_timestamp": "2024-01-15T10:40:00",
        },
    ]

    fieldnames, wide_rows = pivot_sensor_rows_to_wide(
        long_rows, allowed_pollutants=["co", "o3"]
    )
    assert fieldnames == [
        "station_id",
        "station_name",
        "station_longitude",
        "station_latitude",
        "sensor_id",
        "co_ppb",
        "co_ppm",
        "co_unknown",
        "o3_ppm",
        "o3_ug_m3",
        "sensor_timestamp",
    ]
    assert "sensor_unit" not in fieldnames
    assert len(wide_rows) == 6

    pollutant_cols = ["co_ppb", "co_ppm", "co_unknown", "o3_ppm", "o3_ug_m3"]
    collapsed = collapse_wide_rows_hourly(
        wide_rows, pollutant_cols, round_decimals=4
    )
    assert len(collapsed) == 1
    row = collapsed[0]
    assert row["sensor_timestamp"] == "2024-01-15T10:00:00"
    assert float(row["co_ppm"]) == pytest.approx(2.0)
    assert float(row["co_ppb"]) == pytest.approx(2000.0)
    assert float(row["co_unknown"]) == pytest.approx(5.0)
    assert float(row["o3_ppm"]) == pytest.approx(0.03)
    assert float(row["o3_ug_m3"]) == pytest.approx(50.0)


def test_empty_allowed_pollutants_auto_discovers_all_future_pollutants() -> None:
    rows = [
        {
            "station_id": "1",
            "station_name": "Estación",
            "station_longitude": "-100.0",
            "station_latitude": "20.0",
            "sensor_id": "10",
            "sensor_pollutant": "pm1",
            "sensor_unit": "µg/m³",
            "sensor_value": "12.0",
            "sensor_timestamp": "2024-02-01T01:00:00",
        },
        {
            "station_id": "1",
            "station_name": "Estación",
            "station_longitude": "-100.0",
            "station_latitude": "20.0",
            "sensor_id": "11",
            "sensor_pollutant": "bc",
            "sensor_unit": "µg/m³",
            "sensor_value": "1.5",
            "sensor_timestamp": "2024-02-01T01:00:00",
        },
        {
            "station_id": "1",
            "station_name": "Estación",
            "station_longitude": "-100.0",
            "station_latitude": "20.0",
            "sensor_id": "12",
            "sensor_pollutant": "ch4",
            "sensor_unit": "ppb",
            "sensor_value": "1900",
            "sensor_timestamp": "2024-02-01T01:00:00",
        },
    ]

    fieldnames, wide_rows = pivot_sensor_rows_to_wide(rows, allowed_pollutants=[])
    assert fieldnames == [
        "station_id",
        "station_name",
        "station_longitude",
        "station_latitude",
        "sensor_id",
        "bc_ug_m3",
        "ch4_ppb",
        "pm1_ug_m3",
        "sensor_timestamp",
    ]
    assert len(wide_rows) == 3

    # Non-empty allowed_pollutants filters out unlisted pollutants without empty rows.
    filtered_fields, filtered_rows = pivot_sensor_rows_to_wide(
        rows, allowed_pollutants=["pm1", "bc"]
    )
    assert filtered_fields == [
        "station_id",
        "station_name",
        "station_longitude",
        "station_latitude",
        "sensor_id",
        "pm1_ug_m3",
        "bc_ug_m3",
        "sensor_timestamp",
    ]
    assert len(filtered_rows) == 2


def test_collapse_hourly_rounds_using_config_precision_and_sorts_rows() -> None:
    wide_rows = [
        {
            "station_id": "235234",
            "station_name": "Epigmenio González",
            "station_longitude": "-100.41",
            "station_latitude": "20.62",
            "sensor_id": "2",
            "o3_ug_m3": "10.0",
            "sensor_timestamp": "2024-01-01T14:45:00Z",
        },
        {
            "station_id": "235220",
            "station_name": "Félix Osores",
            "station_longitude": "-100.44",
            "station_latitude": "20.65",
            "sensor_id": "1",
            "o3_ug_m3": "10.0",
            "sensor_timestamp": "2024-01-01T15:05:00",
        },
        {
            "station_id": "235220",
            "station_name": "Félix Osores",
            "station_longitude": "-100.44",
            "station_latitude": "20.65",
            "sensor_id": "1",
            "o3_ug_m3": "10.345",
            "sensor_timestamp": "2024-01-01 14:15:00",
        },
        {
            "station_id": "235220",
            "station_name": "Félix Osores",
            "station_longitude": "-100.44",
            "station_latitude": "20.65",
            "sensor_id": "3",
            "o3_ug_m3": "10.0",
            "sensor_timestamp": "2024-01-01T14:55:00",
        },
        {
            "station_id": "235220",
            "station_name": "Félix Osores",
            "station_longitude": "-100.44",
            "station_latitude": "20.65",
            "sensor_id": "4",
            "o3_ug_m3": "bad-float",
            "sensor_timestamp": "2024-01-01T14:59:00",
        },
        {
            "station_id": "235220",
            "station_name": "Félix Osores",
            "station_longitude": "-100.44",
            "station_latitude": "20.65",
            "sensor_id": "5",
            "o3_ug_m3": "50.0",
            "sensor_timestamp": "not-a-timestamp",
        },
    ]

    collapsed = collapse_wide_rows_hourly(
        wide_rows, ["o3_ug_m3"], round_decimals=2
    )
    assert [(r["station_id"], r["sensor_timestamp"]) for r in collapsed] == [
        ("235220", "2024-01-01T14:00:00"),
        ("235220", "2024-01-01T15:00:00"),
        ("235234", "2024-01-01T14:00:00"),
    ]
    # (10.345 + 10.0) / 2 = 10.1725 -> rounded to 2 decimals = 10.17
    assert collapsed[0]["o3_ug_m3"] == "10.17"
    assert collapsed[1]["o3_ug_m3"] == "10.0"

    collapsed_zero = collapse_wide_rows_hourly(
        wide_rows, ["o3_ug_m3"], round_decimals=0
    )
    assert collapsed_zero[0]["o3_ug_m3"] == "10"


def test_stage3_and_stage4_csv_roundtrip_preserves_accents_and_bom(
    tmp_path: Path,
) -> None:
    config = _build_config(
        tmp_path,
        overrides={
            "transform": {
                "pollutants": ["co", "o3"],
                "round_decimals": 3,
                "csv_encoding": "utf-8-sig",
            }
        },
    )
    config.paths.sensor_values_file.parent.mkdir(parents=True, exist_ok=True)
    with open(
        config.paths.sensor_values_file,
        "w",
        newline="",
        encoding=config.transform.csv_encoding,
    ) as handle:
        writer = csv.writer(handle)
        writer.writerow(
            [
                "station_id",
                "station_name",
                "station_longitude",
                "station_latitude",
                "sensor_id",
                "sensor_pollutant",
                "sensor_unit",
                "sensor_value",
                "sensor_timestamp",
            ]
        )
        writer.writerow(
            ["235220", "Félix Osores", "-100.44", "20.65", "10", "o3", "µg/m³", "40.1234", "2024-03-01T08:15:00"]
        )
        writer.writerow(
            ["235220", "Félix Osores", "-100.44", "20.65", "11", "o3", "μg/m³", "60.2345", "2024-03-01T08:45:00"]
        )
        writer.writerow(
            ["235234", "Epigmenio González", "-100.41", "20.62", "20", "co", "ppm", "1.5", "2024-03-01T08:30:00"]
        )

    wide_path = convert_sensor_values_to_wide(config)
    collapsed_path = collapse_sensor_values_wide(config)

    assert wide_path == config.paths.sensor_values_wide_file
    assert collapsed_path == config.paths.sensor_values_collapsed_file
    assert wide_path.read_bytes().startswith(b"\xef\xbb\xbf")
    assert collapsed_path.read_bytes().startswith(b"\xef\xbb\xbf")

    with open(wide_path, "r", newline="", encoding="utf-8-sig") as handle:
        wide_reader = csv.DictReader(handle)
        assert wide_reader.fieldnames == [
            "station_id",
            "station_name",
            "station_longitude",
            "station_latitude",
            "sensor_id",
            "co_ppm",
            "o3_ug_m3",
            "sensor_timestamp",
        ]
        wide_rows = list(wide_reader)
    assert wide_rows[0]["station_name"] == "Félix Osores"
    assert wide_rows[2]["station_name"] == "Epigmenio González"

    with open(collapsed_path, "r", newline="", encoding="utf-8-sig") as handle:
        collapsed_reader = csv.DictReader(handle)
        assert collapsed_reader.fieldnames == [
            "station_id",
            "station_name",
            "station_longitude",
            "station_latitude",
            "sensor_timestamp",
            "co_ppm",
            "o3_ug_m3",
        ]
        collapsed_rows = list(collapsed_reader)

    assert len(collapsed_rows) == 2
    assert collapsed_rows[0]["station_name"] == "Félix Osores"
    assert collapsed_rows[0]["o3_ug_m3"] == "50.179"
    assert collapsed_rows[0]["co_ppm"] == ""
    assert collapsed_rows[1]["station_name"] == "Epigmenio González"
    assert collapsed_rows[1]["co_ppm"] == "1.5"


def test_stage3_and_stage4_raise_file_not_found_when_inputs_missing(
    tmp_path: Path,
) -> None:
    config = _build_config(tmp_path)
    with pytest.raises(FileNotFoundError):
        convert_sensor_values_to_wide(config)
    with pytest.raises(FileNotFoundError):
        collapse_sensor_values_wide(config)


def test_pivot_and_collapse_handle_empty_inputs_non_finite_and_invalid_decimals() -> None:
    fieldnames, wide_rows = pivot_sensor_rows_to_wide([], allowed_pollutants=["co"])
    assert fieldnames == [
        "station_id",
        "station_name",
        "station_longitude",
        "station_latitude",
        "sensor_id",
        "sensor_timestamp",
    ]
    assert wide_rows == []

    collapsed = collapse_wide_rows_hourly(
        [
            {
                "station_id": "1",
                "station_name": "S1",
                "station_longitude": "0",
                "station_latitude": "0",
                "co_ppm": "nan",
                "sensor_timestamp": "2024-01-01T00:10:00",
            },
            {
                "station_id": "1",
                "station_name": "S1",
                "station_longitude": "0",
                "station_latitude": "0",
                "co_ppm": "inf",
                "sensor_timestamp": "2024-01-01T00:20:00",
            },
            {
                "station_id": "1",
                "station_name": "S1",
                "station_longitude": "0",
                "station_latitude": "0",
                "co_ppm": "2.5",
                "sensor_timestamp": "2024-01-01T00:30:00",
            },
        ],
        ["co_ppm"],
        round_decimals=2,
    )
    assert collapsed[0]["co_ppm"] == "2.5"

    with pytest.raises(ValueError):
        collapse_wide_rows_hourly([], ["co_ppm"], round_decimals=-1)
