"""Shared pytest fixtures and temporary project builders for air-data tests."""

from __future__ import annotations

import copy
from collections.abc import Mapping
from pathlib import Path
from typing import Any

DEFAULT_PIPELINE_CONFIG: dict[str, dict[str, Any]] = {
    "paths": {
        "output_dir": "results",
        "api_key_file": "configs/openaq-key.txt",
        "stations_file": "configs/stations.txt",
        "checkpoint_file": "etl_checkpoint.json",
        "log_file": "etl_requests.log",
        "config_snapshot_file": "resolved_config.json",
        "sensor_list_file": "sensor_list.csv",
        "sensor_values_file": "sensor_values.csv",
        "sensor_values_wide_file": "sensor_values_wide.csv",
        "sensor_values_collapsed_file": "sensor_values_collapsed.csv",
        "sensor_values_enriched_file": "sensor_values_enriched.csv",
    },
    "openaq": {
        "api_host": "api.openaq.org",
        "api_key_env_var": "OPENAQ_API_KEY",
        "timeout_seconds": 30.0,
        "request_delay_seconds": 4.0,
        "page_limit": 1000,
        "max_pages_per_sensor": 500,
        "days_per_month": 30,
        "days_per_year": 365,
    },
    "transform": {
        "pollutants": ["co", "no", "no2", "nox", "o3", "so2", "pm10", "pm25"],
        "round_decimals": 4,
        "csv_encoding": "utf-8-sig",
    },
    "weather": {
        "api_host": "archive-api.open-meteo.com",
        "api_path": "/v1/archive",
        "timezone": "GMT",
        "wind_speed_unit": "ms",
        "hourly_variables": [
            "temperature_2m",
            "relative_humidity_2m",
            "wind_speed_10m",
            "wind_direction_10m",
            "surface_pressure",
            "dew_point_2m",
            "precipitation",
            "shortwave_radiation",
            "cloud_cover",
        ],
        "chunk_days": 365,
        "request_delay_seconds": 0.5,
        "timeout_seconds": 30.0,
        "max_retries": 3,
        "retry_backoff_seconds": 2.0,
    },
}


def _deep_merge(
    base: dict[str, Any], overrides: Mapping[str, Any]
) -> dict[str, Any]:
    """Deep-merge ``overrides`` into a copy of ``base``; ``None`` deletes keys."""
    result: dict[str, Any] = copy.deepcopy(base)
    for key, value in overrides.items():
        if value is None:
            result.pop(key, None)
        elif isinstance(value, Mapping) and isinstance(result.get(key), dict):
            result[key] = _deep_merge(result[key], value)
        else:
            result[key] = copy.deepcopy(value)
    return result


def _format_toml_value(value: Any) -> str:
    """Serialize a primitive or flat sequence into a TOML literal."""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        return repr(value)
    if isinstance(value, str):
        escaped = value.replace("\\", "\\\\").replace('"', '\\"')
        return f'"{escaped}"'
    if isinstance(value, (list, tuple)):
        items = ", ".join(_format_toml_value(item) for item in value)
        return f"[{items}]"
    raise TypeError(f"Unsupported TOML test value type: {type(value).__name__}")


def _dump_toml(sections: Mapping[str, Any]) -> str:
    """Serialize a two-level section mapping into TOML text."""
    lines: list[str] = []
    for section_name, section_body in sections.items():
        lines.append(f"[{section_name}]")
        if isinstance(section_body, Mapping):
            for key, value in section_body.items():
                lines.append(f"{key} = {_format_toml_value(value)}")
        lines.append("")
    return "\n".join(lines)


def write_test_project(
    tmp_path: Path, overrides: dict[str, Any] | None = None
) -> tuple[Path, Path]:
    """Create a self-contained temporary project layout for unit and CLI tests.

    Creates ``pyproject.toml``, ``configs/pipeline.toml`` (with optional
    recursive ``overrides`` where ``None`` omits a section or key),
    ``configs/openaq-key.txt``, and ``configs/stations.txt``.

    Args:
        tmp_path: Temporary directory root provided by pytest.
        overrides: Optional nested mapping merged over default TOML sections.

    Returns:
        Tuple of ``(project_root, config_path)``.
    """
    project_root = tmp_path
    configs_dir = project_root / "configs"
    configs_dir.mkdir(parents=True, exist_ok=True)

    (project_root / "pyproject.toml").write_text(
        '[project]\nname = "air-data-test"\nversion = "0.0.0"\n',
        encoding="utf-8",
    )
    (configs_dir / "openaq-key.txt").write_text("test-api-key\n", encoding="utf-8")
    (configs_dir / "stations.txt").write_text("235220\n235234\n", encoding="utf-8")

    merged = (
        _deep_merge(DEFAULT_PIPELINE_CONFIG, overrides)
        if overrides is not None
        else copy.deepcopy(DEFAULT_PIPELINE_CONFIG)
    )
    config_path = configs_dir / "pipeline.toml"
    config_path.write_text(_dump_toml(merged), encoding="utf-8")
    return project_root, config_path
