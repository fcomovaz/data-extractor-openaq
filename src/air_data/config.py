"""Typed TOML configuration loading, root discovery, preflight validation, and snapshots.

All pipeline paths, API parameters, transformation settings, and Open-Meteo
weather parameters are parsed strictly from a TOML configuration file without
hidden defaults. Relative paths in ``[paths]`` are anchored to the discovered
project root containing ``pyproject.toml`` rather than the caller's working
directory.
"""

from __future__ import annotations

import codecs
import json
import logging
import math
import os
import tempfile
import tomllib
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from air_data.models import StartupInputs

logger = logging.getLogger(__name__)

_VALID_WIND_SPEED_UNITS: frozenset[str] = frozenset({"kmh", "ms", "mph", "kn"})


@dataclass(frozen=True, slots=True)
class PathsConfig:
    """Resolved filesystem paths for inputs, intermediates, and outputs.

    Attributes:
        output_dir: Directory where stage outputs, logs, and checkpoints are written.
        checkpoint_file: Path to atomic JSON checkpoint file under ``output_dir``.
        log_file: Path to structured pipeline log file under ``output_dir``.
        config_snapshot_file: Path to non-secret JSON config snapshot under ``output_dir``.
        sensor_list_file: Stage 1 output CSV path under ``output_dir``.
        sensor_values_file: Stage 2 output CSV path under ``output_dir``.
        sensor_values_wide_file: Stage 3 output CSV path under ``output_dir``.
        sensor_values_collapsed_file: Stage 4 output CSV path under ``output_dir``.
        sensor_values_enriched_file: Stage 5 output CSV path under ``output_dir``.
    """

    output_dir: Path
    checkpoint_file: Path
    log_file: Path
    config_snapshot_file: Path
    sensor_list_file: Path
    sensor_values_file: Path
    sensor_values_wide_file: Path
    sensor_values_collapsed_file: Path
    sensor_values_enriched_file: Path


@dataclass(frozen=True, slots=True)
class OpenAQConfig:
    """Validated OpenAQ API extraction configuration.

    Attributes:
        api_host: OpenAQ API hostname (without scheme).
        api_key: Fallback OpenAQ API key declared in TOML (may be empty if env var is set).
        api_key_env_var: Environment variable name checked before ``api_key``.
        stations: Non-empty ordered tuple of OpenAQ station ID strings.
        timeout_seconds: Per-request HTTPS timeout in seconds (``> 0``).
        request_delay_seconds: Delay in seconds between OpenAQ HTTP calls (``>= 0``).
        page_limit: Maximum measurements per OpenAQ page request (``> 0``).
        max_pages_per_sensor: Maximum pages fetched per sensor (``> 0``).
        days_per_month: Day multiplier used for ``--months`` relative ranges (``> 0``).
        days_per_year: Day multiplier used for ``--years`` relative ranges (``> 0``).
    """

    api_host: str
    api_key: str
    api_key_env_var: str
    stations: tuple[str, ...]
    timeout_seconds: float
    request_delay_seconds: float
    page_limit: int
    max_pages_per_sensor: int
    days_per_month: int
    days_per_year: int


@dataclass(frozen=True, slots=True)
class TransformConfig:
    """Validated Stage 3/4 pivoting and hourly aggregation configuration.

    Attributes:
        pollutants: Lowercased base pollutant filter; empty tuple allows all discovered pollutants.
        round_decimals: Decimal places used when rounding Stage 4 hourly averages (``>= 0``).
        csv_encoding: Python text codec used for reading/writing pipeline CSVs.
    """

    pollutants: tuple[str, ...]
    round_decimals: int
    csv_encoding: str


@dataclass(frozen=True, slots=True)
class WeatherConfig:
    """Validated Stage 5 Open-Meteo ERA5 weather enrichment configuration.

    Attributes:
        api_host: Open-Meteo archive API hostname (without scheme).
        api_path: Open-Meteo archive API endpoint path.
        timezone: Open-Meteo timezone parameter (e.g., ``"GMT"`` or ``"UTC"``);
            must resolve to UTC/GMT because returned naive timestamps are
            parsed and aligned as UTC.
        wind_speed_unit: Open-Meteo wind speed unit code in ``{"kmh", "ms", "mph", "kn"}``.
        hourly_variables: Non-empty ordered tuple of Open-Meteo hourly variable names.
        chunk_days: Maximum inclusive days per archive HTTP query (``> 0``).
        request_delay_seconds: Delay in seconds between Open-Meteo HTTP calls (``>= 0``).
        timeout_seconds: Per-request HTTPS timeout in seconds (``> 0``).
        max_retries: Retry attempts on transient HTTP 429/5xx or socket errors (``>= 0``).
        retry_backoff_seconds: Base exponential backoff interval in seconds (``>= 0``).
    """

    api_host: str
    api_path: str
    timezone: str
    wind_speed_unit: str
    hourly_variables: tuple[str, ...]
    chunk_days: int
    request_delay_seconds: float
    timeout_seconds: float
    max_retries: int
    retry_backoff_seconds: float


@dataclass(frozen=True, slots=True)
class PipelineConfig:
    """Complete immutable configuration for a pipeline invocation.

    Attributes:
        project_root: Resolved directory containing ``pyproject.toml``.
        config_path: Resolved path to the source TOML configuration file.
        paths: Resolved filesystem paths configuration.
        openaq: Validated OpenAQ extraction settings.
        transform: Validated CSV transformation settings.
        weather: Validated Open-Meteo enrichment settings.
    """

    project_root: Path
    config_path: Path
    paths: PathsConfig
    openaq: OpenAQConfig
    transform: TransformConfig
    weather: WeatherConfig


def find_project_root(start: Path | None = None) -> Path:
    """Walk parent directories from ``start`` to locate ``pyproject.toml``.

    Args:
        start: Starting directory or file path. Defaults to this module's path
            so callers remain independent of the current working directory.

    Returns:
        Resolved directory path containing ``pyproject.toml``.

    Raises:
        FileNotFoundError: If no ancestor directory contains ``pyproject.toml``.
    """
    origin = Path(__file__).resolve() if start is None else start.resolve()
    if origin.is_file():
        origin = origin.parent

    for candidate in (origin, *origin.parents):
        if (candidate / "pyproject.toml").is_file():
            return candidate

    raise FileNotFoundError(
        f"Could not locate pyproject.toml starting from {origin}."
    )


def resolve_config_path(config_arg: Path, project_root: Path) -> Path:
    """Resolve a CLI ``--config`` path against CWD or ``project_root``.

    Args:
        config_arg: Configuration path provided by caller or CLI.
        project_root: Project root directory used to anchor relative paths.

    Returns:
        Resolved configuration path: absolute paths are returned as-is,
        existing relative paths resolve against CWD, and missing relative paths
        anchor under ``project_root``.
    """
    if config_arg.is_absolute():
        return config_arg
    if config_arg.exists():
        return config_arg.resolve()
    return (project_root / config_arg).resolve()


def _require_key(
    table: Mapping[str, Any],
    section: str,
    key: str,
    expected_type: type[Any] | tuple[type[Any], ...],
) -> Any:
    """Extract and type-check a mandatory TOML key without fallback defaults."""
    section_value = table.get(section)
    if not isinstance(section_value, Mapping):
        raise ValueError(f"Missing required config section [{section}].")
    if key not in section_value:
        raise ValueError(f"Missing required config key [{section}].{key}.")

    value = section_value[key]
    if expected_type is float:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(
                f"Config key [{section}].{key} must be a number, got {type(value).__name__}."
            )
        numeric = float(value)
        if not math.isfinite(numeric):
            raise ValueError(f"Config key [{section}].{key} must be finite.")
        return numeric

    if expected_type is int:
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(
                f"Config key [{section}].{key} must be an integer, got {type(value).__name__}."
            )
        return value

    if expected_type is str:
        if not isinstance(value, str) or not value.strip():
            raise ValueError(
                f"Config key [{section}].{key} must be a non-empty string."
            )
        return value.strip()

    if not isinstance(value, expected_type):
        raise ValueError(
            f"Config key [{section}].{key} has invalid type {type(value).__name__}."
        )
    return value


def _require_positive_int(table: Mapping[str, Any], section: str, key: str) -> int:
    """Validate an integer key strictly greater than zero."""
    value = _require_key(table, section, key, int)
    if value <= 0:
        raise ValueError(f"Config key [{section}].{key} must be > 0, got {value}.")
    return value


def _require_non_negative_int(table: Mapping[str, Any], section: str, key: str) -> int:
    """Validate an integer key greater than or equal to zero."""
    value = _require_key(table, section, key, int)
    if value < 0:
        raise ValueError(f"Config key [{section}].{key} must be >= 0, got {value}.")
    return value


def _require_positive_float(table: Mapping[str, Any], section: str, key: str) -> float:
    """Validate a finite numeric key strictly greater than zero."""
    value = _require_key(table, section, key, float)
    if value <= 0.0:
        raise ValueError(f"Config key [{section}].{key} must be > 0, got {value}.")
    return value


def _require_non_negative_float(
    table: Mapping[str, Any], section: str, key: str
) -> float:
    """Validate a finite numeric key greater than or equal to zero."""
    value = _require_key(table, section, key, float)
    if value < 0.0:
        raise ValueError(f"Config key [{section}].{key} must be >= 0, got {value}.")
    return value


def _require_string_list(
    table: Mapping[str, Any],
    section: str,
    key: str,
    *,
    allow_empty: bool,
    lowercase: bool = False,
) -> tuple[str, ...]:
    """Validate a TOML array of non-empty strings."""
    raw_items = _require_key(table, section, key, list)
    if not allow_empty and not raw_items:
        raise ValueError(f"Config key [{section}].{key} must not be empty.")

    cleaned: list[str] = []
    for index, item in enumerate(raw_items):
        if not isinstance(item, str) or not item.strip():
            raise ValueError(
                f"Config key [{section}].{key}[{index}] must be a non-empty string."
            )
        normalized = item.strip()
        cleaned.append(normalized.lower() if lowercase else normalized)
    return tuple(cleaned)


def _anchor_path(raw_path: str, anchor: Path) -> Path:
    """Anchor a relative path to ``anchor`` while keeping absolute paths unchanged."""
    candidate = Path(raw_path)
    if candidate.is_absolute():
        return candidate
    return (anchor / candidate).resolve()


def _require_optional_string(table: Mapping[str, Any], section: str, key: str) -> str:
    """Validate a required TOML string key that may be empty."""
    section_value = table.get(section)
    if not isinstance(section_value, Mapping):
        raise ValueError(f"Missing required config section [{section}].")
    if key not in section_value:
        raise ValueError(f"Missing required config key [{section}].{key}.")
    value = section_value[key]
    if not isinstance(value, str):
        raise ValueError(
            f"Config key [{section}].{key} must be a string, got {type(value).__name__}."
        )
    return value.strip()


def _require_station_list(
    table: Mapping[str, Any], section: str, key: str
) -> tuple[str, ...]:
    """Validate a non-empty TOML array of station IDs (strings or integers)."""
    raw_items = _require_key(table, section, key, list)
    if not raw_items:
        raise ValueError(f"Config key [{section}].{key} must not be empty.")

    stations: list[str] = []
    for index, item in enumerate(raw_items):
        if isinstance(item, bool) or not isinstance(item, (str, int)):
            raise ValueError(
                f"Config key [{section}].{key}[{index}] must be a string or integer."
            )
        cleaned = str(item).strip()
        if not cleaned:
            raise ValueError(
                f"Config key [{section}].{key}[{index}] must not be blank."
            )
        stations.append(cleaned)
    return tuple(stations)


def _parse_paths_config(table: Mapping[str, Any], project_root: Path) -> PathsConfig:
    """Parse and resolve ``[paths]`` relative to ``project_root`` and ``output_dir``."""
    output_dir = _anchor_path(
        _require_key(table, "paths", "output_dir", str), project_root
    )
    return PathsConfig(
        output_dir=output_dir,
        checkpoint_file=_anchor_path(
            _require_key(table, "paths", "checkpoint_file", str), output_dir
        ),
        log_file=_anchor_path(
            _require_key(table, "paths", "log_file", str), output_dir
        ),
        config_snapshot_file=_anchor_path(
            _require_key(table, "paths", "config_snapshot_file", str), output_dir
        ),
        sensor_list_file=_anchor_path(
            _require_key(table, "paths", "sensor_list_file", str), output_dir
        ),
        sensor_values_file=_anchor_path(
            _require_key(table, "paths", "sensor_values_file", str), output_dir
        ),
        sensor_values_wide_file=_anchor_path(
            _require_key(table, "paths", "sensor_values_wide_file", str), output_dir
        ),
        sensor_values_collapsed_file=_anchor_path(
            _require_key(table, "paths", "sensor_values_collapsed_file", str),
            output_dir,
        ),
        sensor_values_enriched_file=_anchor_path(
            _require_key(table, "paths", "sensor_values_enriched_file", str),
            output_dir,
        ),
    )


def _parse_openaq_config(table: Mapping[str, Any]) -> OpenAQConfig:
    """Parse and validate ``[openaq]`` parameters."""
    return OpenAQConfig(
        api_host=_require_key(table, "openaq", "api_host", str),
        api_key=_require_optional_string(table, "openaq", "api_key"),
        api_key_env_var=_require_key(table, "openaq", "api_key_env_var", str),
        stations=_require_station_list(table, "openaq", "stations"),
        timeout_seconds=_require_positive_float(table, "openaq", "timeout_seconds"),
        request_delay_seconds=_require_non_negative_float(
            table, "openaq", "request_delay_seconds"
        ),
        page_limit=_require_positive_int(table, "openaq", "page_limit"),
        max_pages_per_sensor=_require_positive_int(
            table, "openaq", "max_pages_per_sensor"
        ),
        days_per_month=_require_positive_int(table, "openaq", "days_per_month"),
        days_per_year=_require_positive_int(table, "openaq", "days_per_year"),
    )


def _parse_transform_config(table: Mapping[str, Any]) -> TransformConfig:
    """Parse and validate ``[transform]`` parameters."""
    csv_encoding = _require_key(table, "transform", "csv_encoding", str)
    try:
        codecs.lookup(csv_encoding)
    except LookupError as exc:
        raise ValueError(
            f"Config key [transform].csv_encoding is not a valid Python codec: {csv_encoding!r}."
        ) from exc

    return TransformConfig(
        pollutants=_require_string_list(
            table, "transform", "pollutants", allow_empty=True, lowercase=True
        ),
        round_decimals=_require_non_negative_int(table, "transform", "round_decimals"),
        csv_encoding=csv_encoding,
    )


def _parse_weather_config(table: Mapping[str, Any]) -> WeatherConfig:
    """Parse and validate ``[weather]`` parameters."""
    wind_speed_unit = _require_key(table, "weather", "wind_speed_unit", str)
    if wind_speed_unit not in _VALID_WIND_SPEED_UNITS:
        allowed = ", ".join(sorted(_VALID_WIND_SPEED_UNITS))
        raise ValueError(
            f"Config key [weather].wind_speed_unit must be one of {{{allowed}}}, "
            f"got {wind_speed_unit!r}."
        )

    return WeatherConfig(
        api_host=_require_key(table, "weather", "api_host", str),
        api_path=_require_key(table, "weather", "api_path", str),
        timezone=_require_key(table, "weather", "timezone", str),
        wind_speed_unit=wind_speed_unit,
        hourly_variables=_require_string_list(
            table, "weather", "hourly_variables", allow_empty=False, lowercase=False
        ),
        chunk_days=_require_positive_int(table, "weather", "chunk_days"),
        request_delay_seconds=_require_non_negative_float(
            table, "weather", "request_delay_seconds"
        ),
        timeout_seconds=_require_positive_float(table, "weather", "timeout_seconds"),
        max_retries=_require_non_negative_int(table, "weather", "max_retries"),
        retry_backoff_seconds=_require_non_negative_float(
            table, "weather", "retry_backoff_seconds"
        ),
    )


def _determine_root_and_config(
    config_path: Path, project_root: Path | None
) -> tuple[Path, Path]:
    """Resolve ``(project_root, config_path)`` without relying on caller CWD."""
    if project_root is not None:
        resolved_root = project_root.resolve()
        return resolved_root, resolve_config_path(config_path, resolved_root)

    if config_path.is_absolute() or config_path.exists():
        resolved_cfg = config_path.resolve()
        try:
            resolved_root = find_project_root(resolved_cfg)
        except FileNotFoundError:
            resolved_root = find_project_root()
        return resolved_root, resolved_cfg

    resolved_root = find_project_root()
    return resolved_root, resolve_config_path(config_path, resolved_root)


def load_config(
    config_path: Path, *, project_root: Path | None = None
) -> PipelineConfig:
    """Load, validate, and anchor a TOML pipeline configuration file.

    Args:
        config_path: Path to the TOML configuration file.
        project_root: Optional explicit project root override. When omitted,
            ``pyproject.toml`` is discovered by walking parent directories.

    Returns:
        Validated immutable ``PipelineConfig`` with paths anchored to
        ``project_root`` and output files placed inside ``paths.output_dir``.

    Raises:
        FileNotFoundError: If ``pyproject.toml`` or ``config_path`` cannot be found.
        ValueError: If TOML syntax is invalid or any required key is missing,
            mistyped, or outside permitted bounds.
    """
    resolved_root, resolved_cfg_path = _determine_root_and_config(
        config_path, project_root
    )
    if not resolved_cfg_path.is_file():
        raise FileNotFoundError(
            f"Pipeline configuration file not found: {resolved_cfg_path}"
        )

    with open(resolved_cfg_path, "rb") as handle:
        raw_table = tomllib.load(handle)

    paths = _parse_paths_config(raw_table, resolved_root)
    openaq = _parse_openaq_config(raw_table)
    transform = _parse_transform_config(raw_table)
    weather = _parse_weather_config(raw_table)

    logger.debug(
        "Loaded pipeline configuration from %s (root=%s)",
        resolved_cfg_path,
        resolved_root,
    )
    return PipelineConfig(
        project_root=resolved_root,
        config_path=resolved_cfg_path,
        paths=paths,
        openaq=openaq,
        transform=transform,
        weather=weather,
    )


def _resolve_api_key(config: PipelineConfig, env: Mapping[str, str]) -> str:
    """Resolve OpenAQ API key from configured env var first, then TOML ``openaq.api_key``."""
    env_var = config.openaq.api_key_env_var
    env_value = env.get(env_var, "").strip()
    if env_value:
        logger.debug("Resolved OpenAQ API key from environment variable %s", env_var)
        return env_value

    toml_value = config.openaq.api_key.strip()
    if toml_value:
        logger.debug("Resolved OpenAQ API key from TOML configuration")
        return toml_value

    raise ValueError(
        f"OpenAQ API key is empty. Set environment variable {env_var} "
        f"or provide [openaq].api_key in {config.config_path}."
    )


def validate_startup_inputs(
    config: PipelineConfig, *, environ: Mapping[str, str] | None = None
) -> StartupInputs:
    """Validate API credentials and station inputs before touching outputs or APIs.

    Checks ``config.openaq.api_key_env_var`` in ``environ`` first and falls back
    to ``config.openaq.api_key`` when the environment variable is unset or blank.
    Uses the validated station IDs from ``config.openaq.stations``.

    Args:
        config: Validated ``PipelineConfig`` instance.
        environ: Optional environment mapping for testing; defaults to ``os.environ``.

    Returns:
        ``StartupInputs`` containing the non-empty API key and station IDs.

    Raises:
        ValueError: If no non-empty OpenAQ API key is available.
    """
    env = os.environ if environ is None else environ
    api_key = _resolve_api_key(config, env)
    station_ids = config.openaq.stations
    logger.info("Preflight passed for %d station(s)", len(station_ids))
    return StartupInputs(api_key=api_key, station_ids=station_ids)


def write_config_snapshot(
    config: PipelineConfig,
    *,
    stage: str,
    datetime_from: str | None,
    datetime_to: str | None,
    weather_units: Mapping[str, str] | None = None,
) -> Path:
    """Write a reproducible, secret-free JSON snapshot of the resolved configuration.

    Args:
        config: Resolved ``PipelineConfig`` instance.
        stage: Pipeline stage name executed in this run.
        datetime_from: Resolved inclusive UTC start timestamp filter or ``None``.
        datetime_to: Resolved inclusive UTC end timestamp filter or ``None``.
        weather_units: Optional mapping of observed Open-Meteo ``hourly_units``.

    Returns:
        Path to the written JSON snapshot file.

    Raises:
        OSError: If creating the output directory, writing the temporary file,
            or atomically replacing the snapshot file fails.
    """
    snapshot_path = config.paths.config_snapshot_file
    snapshot_path.parent.mkdir(parents=True, exist_ok=True)

    payload: dict[str, Any] = {
        "stage": stage,
        "datetime_from": datetime_from,
        "datetime_to": datetime_to,
        "project_root": str(config.project_root),
        "config_path": str(config.config_path),
        "paths": {
            "output_dir": str(config.paths.output_dir),
            "checkpoint_file": str(config.paths.checkpoint_file),
            "log_file": str(config.paths.log_file),
            "config_snapshot_file": str(config.paths.config_snapshot_file),
            "sensor_list_file": str(config.paths.sensor_list_file),
            "sensor_values_file": str(config.paths.sensor_values_file),
            "sensor_values_wide_file": str(config.paths.sensor_values_wide_file),
            "sensor_values_collapsed_file": str(
                config.paths.sensor_values_collapsed_file
            ),
            "sensor_values_enriched_file": str(
                config.paths.sensor_values_enriched_file
            ),
        },
        "openaq": {
            "api_host": config.openaq.api_host,
            "api_key_env_var": config.openaq.api_key_env_var,
            "stations": list(config.openaq.stations),
            "timeout_seconds": config.openaq.timeout_seconds,
            "request_delay_seconds": config.openaq.request_delay_seconds,
            "page_limit": config.openaq.page_limit,
            "max_pages_per_sensor": config.openaq.max_pages_per_sensor,
            "days_per_month": config.openaq.days_per_month,
            "days_per_year": config.openaq.days_per_year,
        },
        "transform": {
            "pollutants": list(config.transform.pollutants),
            "round_decimals": config.transform.round_decimals,
            "csv_encoding": config.transform.csv_encoding,
        },
        "weather": {
            "api_host": config.weather.api_host,
            "api_path": config.weather.api_path,
            "timezone": config.weather.timezone,
            "wind_speed_unit": config.weather.wind_speed_unit,
            "hourly_variables": list(config.weather.hourly_variables),
            "chunk_days": config.weather.chunk_days,
            "request_delay_seconds": config.weather.request_delay_seconds,
            "timeout_seconds": config.weather.timeout_seconds,
            "max_retries": config.weather.max_retries,
            "retry_backoff_seconds": config.weather.retry_backoff_seconds,
        },
        "weather_units": dict(weather_units) if weather_units is not None else {},
    }

    serialized = json.dumps(payload, indent=2, ensure_ascii=False) + "\n"
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=snapshot_path.parent,
            prefix=f".{snapshot_path.stem}.",
            suffix=".tmp",
            delete=False,
        ) as handle:
            handle.write(serialized)
            tmp_path = Path(handle.name)
        tmp_path.replace(snapshot_path)
    except Exception:
        if tmp_path is not None and tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise

    logger.info("Wrote config snapshot to %s", snapshot_path)
    return snapshot_path
