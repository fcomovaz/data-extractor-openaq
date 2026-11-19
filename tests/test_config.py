"""Unit tests for typed configuration loading, preflight validation, and snapshots."""

from __future__ import annotations

import json
from dataclasses import FrozenInstanceError
from datetime import date
from pathlib import Path
from typing import Any

import pytest
from conftest import write_test_project

from air_data.config import (
    find_project_root,
    load_config,
    resolve_config_path,
    validate_startup_inputs,
    write_config_snapshot,
)
from air_data.models import StartupInputs, StationDateSpan, WeatherSeries


def _collect_dict_keys(obj: Any) -> set[str]:
    """Recursively collect all dictionary keys inside a JSON-like structure."""
    keys: set[str] = set()
    if isinstance(obj, dict):
        for key, value in obj.items():
            keys.add(str(key))
            keys.update(_collect_dict_keys(value))
    elif isinstance(obj, list):
        for item in obj:
            keys.update(_collect_dict_keys(item))
    return keys


def test_models_dataclasses_are_frozen_and_slotted() -> None:
    """Verify domain containers enforce immutability and slots."""
    startup = StartupInputs(api_key="k", station_ids=("1",))
    series = WeatherSeries(records_by_hour={}, units={"temperature_2m": "°C"})
    span = StationDateSpan(
        station_id="1",
        latitude=20.6,
        longitude=-100.4,
        start_date=date(2025, 1, 1),
        end_date=date(2025, 1, 2),
    )
    for instance in (startup, series, span):
        assert not hasattr(instance, "__dict__")
    with pytest.raises(FrozenInstanceError):
        startup.api_key = "other"  # type: ignore[misc]


def test_find_project_root_and_resolve_config_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify pyproject.toml discovery and CWD-aware config path resolution."""
    project_dir = tmp_path / "proj"
    other_cwd = tmp_path / "other_cwd"
    other_cwd.mkdir()
    _, config_path = write_test_project(project_dir)

    nested_dir = project_dir / "src" / "air_data"
    nested_dir.mkdir(parents=True)
    assert find_project_root(nested_dir) == project_dir.resolve()
    assert find_project_root(config_path) == project_dir.resolve()

    with pytest.raises(FileNotFoundError):
        find_project_root(other_cwd)

    local_cfg = other_cwd / "local.toml"
    local_cfg.write_text("[paths]\n", encoding="utf-8")
    monkeypatch.chdir(other_cwd)

    assert resolve_config_path(config_path, project_dir) == config_path
    assert resolve_config_path(Path("local.toml"), project_dir) == local_cfg.resolve()
    assert (
        resolve_config_path(Path("configs/pipeline.toml"), project_dir)
        == config_path.resolve()
    )


def test_load_config_anchors_paths_independently_of_cwd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify relative TOML paths resolve against project_root regardless of CWD."""
    project_dir = tmp_path / "proj"
    other_cwd = tmp_path / "elsewhere"
    other_cwd.mkdir()
    _, config_path = write_test_project(project_dir)

    monkeypatch.chdir(other_cwd)
    cfg = load_config(config_path)

    expected_root = project_dir.resolve()
    expected_out = (expected_root / "results").resolve()
    assert cfg.project_root == expected_root
    assert cfg.config_path == config_path.resolve()
    assert cfg.paths.output_dir == expected_out
    assert cfg.paths.api_key_file == (expected_root / "configs" / "openaq-key.txt").resolve()
    assert cfg.paths.stations_file == (expected_root / "configs" / "stations.txt").resolve()
    assert cfg.paths.checkpoint_file == expected_out / "etl_checkpoint.json"
    assert cfg.paths.log_file == expected_out / "etl_requests.log"
    assert cfg.paths.config_snapshot_file == expected_out / "resolved_config.json"
    assert cfg.paths.sensor_list_file == expected_out / "sensor_list.csv"
    assert cfg.paths.sensor_values_file == expected_out / "sensor_values.csv"
    assert cfg.paths.sensor_values_wide_file == expected_out / "sensor_values_wide.csv"
    assert cfg.paths.sensor_values_collapsed_file == expected_out / "sensor_values_collapsed.csv"
    assert cfg.paths.sensor_values_enriched_file == expected_out / "sensor_values_enriched.csv"


@pytest.mark.parametrize(
    "overrides",
    [
        {"paths": None},
        {"openaq": None},
        {"transform": None},
        {"weather": None},
        {"paths": {"sensor_values_enriched_file": None}},
        {"openaq": {"page_limit": None}},
        {"transform": {"csv_encoding": None}},
        {"weather": {"chunk_days": None}},
    ],
)
def test_load_config_raises_on_missing_required_key(
    tmp_path: Path, overrides: dict[str, Any]
) -> None:
    """Verify missing TOML sections or required keys fail loudly."""
    _, config_path = write_test_project(tmp_path, overrides=overrides)
    with pytest.raises(ValueError, match="Missing required config"):
        load_config(config_path)


def test_load_config_raises_when_file_missing(tmp_path: Path) -> None:
    """Verify missing config file raises FileNotFoundError."""
    project_root, _ = write_test_project(tmp_path)
    with pytest.raises(FileNotFoundError):
        load_config(project_root / "configs" / "nonexistent.toml", project_root=project_root)


@pytest.mark.parametrize(
    "overrides",
    [
        {"openaq": {"page_limit": 0}},
        {"openaq": {"page_limit": -10}},
        {"openaq": {"page_limit": True}},
        {"openaq": {"page_limit": 10.5}},
        {"openaq": {"max_pages_per_sensor": 0}},
        {"openaq": {"timeout_seconds": 0.0}},
        {"openaq": {"timeout_seconds": True}},
        {"openaq": {"request_delay_seconds": -0.5}},
        {"openaq": {"days_per_month": 0}},
        {"openaq": {"days_per_year": 0}},
        {"transform": {"round_decimals": -1}},
        {"transform": {"csv_encoding": "   "}},
        {"transform": {"csv_encoding": "not-a-real-encoding-xyz"}},
        {"weather": {"wind_speed_unit": "knots"}},
        {"weather": {"hourly_variables": []}},
        {"weather": {"hourly_variables": ["temperature_2m", "  "]}},
        {"weather": {"chunk_days": 0}},
        {"weather": {"request_delay_seconds": -1.0}},
        {"weather": {"timeout_seconds": -1.0}},
        {"weather": {"max_retries": -1}},
        {"weather": {"retry_backoff_seconds": -0.1}},
    ],
)
def test_load_config_raises_on_invalid_bounds(
    tmp_path: Path, overrides: dict[str, Any]
) -> None:
    """Verify out-of-bounds or mistyped TOML parameters raise ValueError."""
    _, config_path = write_test_project(tmp_path, overrides=overrides)
    with pytest.raises(ValueError):
        load_config(config_path)


def test_load_config_normalizes_pollutants_and_accepts_zero_edge_bounds(
    tmp_path: Path,
) -> None:
    """Verify pollutant normalization, empty pollutant list, and valid zero bounds."""
    _, config_path = write_test_project(
        tmp_path,
        overrides={
            "openaq": {"timeout_seconds": 15, "request_delay_seconds": 0},
            "transform": {"pollutants": ["CO", " O3 ", "PM25"], "round_decimals": 0},
            "weather": {
                "wind_speed_unit": "kmh",
                "request_delay_seconds": 0,
                "max_retries": 0,
                "retry_backoff_seconds": 0,
            },
        },
    )
    cfg = load_config(config_path)
    assert cfg.openaq.timeout_seconds == 15.0
    assert cfg.openaq.request_delay_seconds == 0.0
    assert cfg.transform.pollutants == ("co", "o3", "pm25")
    assert cfg.transform.round_decimals == 0
    assert cfg.weather.wind_speed_unit == "kmh"

    _, empty_pollutants_cfg_path = write_test_project(
        tmp_path / "all_pollutants",
        overrides={"transform": {"pollutants": []}},
    )
    cfg_all = load_config(empty_pollutants_cfg_path)
    assert cfg_all.transform.pollutants == ()


def test_validate_startup_inputs_accepts_env_var_without_key_file(
    tmp_path: Path,
) -> None:
    """Verify configured API key env var succeeds even when openaq-key.txt is absent."""
    project_root, config_path = write_test_project(
        tmp_path,
        overrides={"openaq": {"api_key_env_var": "CUSTOM_OPENAQ_KEY"}},
    )
    (project_root / "configs" / "openaq-key.txt").unlink()
    cfg = load_config(config_path)

    startup = validate_startup_inputs(
        cfg, environ={"CUSTOM_OPENAQ_KEY": "  env-secret-token  "}
    )
    assert startup == StartupInputs(
        api_key="env-secret-token",
        station_ids=("235220", "235234"),
    )


def test_validate_startup_inputs_fails_when_key_and_env_missing(
    tmp_path: Path,
) -> None:
    """Verify missing or empty API key fails fast with FileNotFoundError or ValueError."""
    project_root, config_path = write_test_project(tmp_path)
    key_path = project_root / "configs" / "openaq-key.txt"
    cfg = load_config(config_path)

    key_path.unlink()
    with pytest.raises(FileNotFoundError, match="OPENAQ_API_KEY"):
        validate_startup_inputs(cfg, environ={})

    key_path.write_text("   \n\t\n", encoding="utf-8")
    with pytest.raises(ValueError, match="empty"):
        validate_startup_inputs(cfg, environ={"OPENAQ_API_KEY": "   "})


def test_validate_startup_inputs_fails_when_stations_missing_or_empty(
    tmp_path: Path,
) -> None:
    """Verify missing, blank, or comment-only stations file fails fast."""
    project_root, config_path = write_test_project(tmp_path)
    stations_path = project_root / "configs" / "stations.txt"
    cfg = load_config(config_path)

    stations_path.unlink()
    with pytest.raises(FileNotFoundError, match="Stations file"):
        validate_startup_inputs(cfg, environ={"OPENAQ_API_KEY": "ok"})

    stations_path.write_text("", encoding="utf-8")
    with pytest.raises(ValueError, match="No station IDs"):
        validate_startup_inputs(cfg, environ={"OPENAQ_API_KEY": "ok"})

    stations_path.write_text("# only a comment\n\n   # another\n", encoding="utf-8")
    with pytest.raises(ValueError, match="No station IDs"):
        validate_startup_inputs(cfg, environ={"OPENAQ_API_KEY": "ok"})


def test_validate_startup_inputs_ignores_comments_and_blank_lines(
    tmp_path: Path,
) -> None:
    """Verify stations parser strips BOM, whitespace, blank lines, and # comments."""
    project_root, config_path = write_test_project(tmp_path)
    stations_path = project_root / "configs" / "stations.txt"
    stations_path.write_text(
        "\ufeff# Queretaro monitoring sites\n\n  235220  \n# disabled\n480392 # Centro\n   \n",
        encoding="utf-8",
    )
    cfg = load_config(config_path)

    startup = validate_startup_inputs(cfg, environ={})
    assert startup == StartupInputs(
        api_key="test-api-key",
        station_ids=("235220", "480392"),
    )


def test_write_config_snapshot_omits_api_key_and_records_weather_units(
    tmp_path: Path,
) -> None:
    """Verify resolved_config.json excludes secrets and records run metadata/units."""
    project_root, config_path = write_test_project(tmp_path)
    secret = "SUPER_SECRET_OPENAQ_TOKEN_DO_NOT_LEAK"
    (project_root / "configs" / "openaq-key.txt").write_text(
        f"{secret}\n", encoding="utf-8"
    )
    cfg = load_config(config_path)
    startup = validate_startup_inputs(cfg, environ={})
    assert startup.api_key == secret

    units = {"temperature_2m": "°C", "wind_speed_10m": "m/s"}
    snapshot_path = write_config_snapshot(
        cfg,
        stage="enrich-weather",
        datetime_from="2025-01-01T00:00:00Z",
        datetime_to="2025-01-31T23:00:00Z",
        weather_units=units,
    )

    assert snapshot_path == cfg.paths.config_snapshot_file
    assert snapshot_path.is_file()
    raw_text = snapshot_path.read_text(encoding="utf-8")
    assert secret not in raw_text

    parsed = json.loads(raw_text)
    assert "api_key" not in _collect_dict_keys(parsed)
    assert parsed["stage"] == "enrich-weather"
    assert parsed["datetime_from"] == "2025-01-01T00:00:00Z"
    assert parsed["datetime_to"] == "2025-01-31T23:00:00Z"
    assert parsed["weather_units"] == units
    assert parsed["openaq"]["api_host"] == "api.openaq.org"
    assert parsed["paths"]["output_dir"] == str(cfg.paths.output_dir)
