"""Command-line entry point and 5-stage pipeline orchestrator for air-data.

Orchestrates the end-to-end air-quality and meteorological ETL pipeline
configured via ``configs/general_config.toml``:
    1. ``extract-list``: Fetch OpenAQ station metadata and sensor catalogs to
       ``results/sensor_list.csv``.
    2. ``extract-values``: Fetch paginated OpenAQ measurements to
       ``results/sensor_values.csv``.
    3. ``convert-wide``: Pivot raw rows to unit-tagged ASCII columns in
       ``results/sensor_values_wide.csv``.
    4. ``collapse-wide``: Aggregate hourly UTC means per station into
       ``results/sensor_values_collapsed.csv``.
    5. ``enrich-weather``: Left-join Open-Meteo ERA5 hourly meteorology onto
       hourly station rows in ``results/sensor_values_enriched.csv``.

Prerequisites:
    - TOML configuration file (for example, ``configs/general_config.toml``).
    - OpenAQ API key in ``OPENAQ_API_KEY`` or ``openaq.api_key`` in the TOML file.
    - Non-empty station ID list in ``openaq.stations`` in the TOML file.

Example Invocations:
    python -m air_data --config configs/general_config.toml
    python -m air_data --config configs/general_config.toml --months 3
    python -m air_data --config configs/general_config.toml --stage enrich-weather
"""

from __future__ import annotations

import argparse
import logging
import time
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from air_data.config import (
    PipelineConfig,
    load_config,
    validate_startup_inputs,
    write_config_snapshot,
)
from air_data.extractors import extract_sensor_list, extract_sensor_values
from air_data.models import OpenAQClientProtocol, StartupInputs, WeatherClientProtocol
from air_data.openaq_client import OpenAQClient, OpenAQError
from air_data.state import CheckpointManager
from air_data.time_utils import compute_relative_start_iso, parse_utc_timestamp
from air_data.transformers import (
    collapse_sensor_values_wide,
    convert_sensor_values_to_wide,
)
from air_data.weather import enrich_with_weather
from air_data.weather_client import OpenMeteoClient, OpenMeteoError

logger = logging.getLogger(__name__)

STAGES: tuple[str, ...] = (
    "all",
    "extract-list",
    "extract-values",
    "convert-wide",
    "collapse-wide",
    "enrich-weather",
)
LOG_LEVELS: tuple[str, ...] = ("DEBUG", "INFO", "WARNING", "ERROR")
_MANAGED_HANDLER_ATTR = "_air_data_managed_handler"
_LOG_FORMAT = "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s"
_LOG_DATE_FORMAT = "%Y-%m-%d %H:%M:%S"


def _remove_managed_handlers(*, file_only: bool = False) -> None:
    """Detach and close logging handlers previously installed by ``configure_logging``."""
    root_logger = logging.getLogger()
    for handler in list(root_logger.handlers):
        if not getattr(handler, _MANAGED_HANDLER_ATTR, False):
            continue
        if file_only and not isinstance(handler, logging.FileHandler):
            continue
        root_logger.removeHandler(handler)
        handler.close()


def configure_logging(level: str, log_file: Path | None = None) -> None:
    """Configure root logging once at the CLI boundary.

    Preserves external handlers (such as pytest ``caplog`` handlers) while
    replacing any handlers previously created by this function.

    Args:
        level: Logging level name (``DEBUG``, ``INFO``, ``WARNING``, or ``ERROR``).
        log_file: Optional file path for persistent UTF-8 log output.

    Raises:
        ValueError: If ``level`` is not a recognized logging level name.
    """
    normalized = level.strip().upper()
    numeric_level = getattr(logging, normalized, None)
    if not isinstance(numeric_level, int):
        raise ValueError(f"Unsupported log level: {level!r}")

    root_logger = logging.getLogger()
    root_logger.setLevel(numeric_level)
    _remove_managed_handlers(file_only=False)

    formatter = logging.Formatter(_LOG_FORMAT, datefmt=_LOG_DATE_FORMAT)

    stream_handler = logging.StreamHandler()
    stream_handler.setLevel(numeric_level)
    stream_handler.setFormatter(formatter)
    setattr(stream_handler, _MANAGED_HANDLER_ATTR, True)
    root_logger.addHandler(stream_handler)

    if log_file is not None:
        log_file.parent.mkdir(parents=True, exist_ok=True)
        file_handler = logging.FileHandler(log_file, mode="a", encoding="utf-8")
        file_handler.setLevel(numeric_level)
        file_handler.setFormatter(formatter)
        setattr(file_handler, _MANAGED_HANDLER_ATTR, True)
        root_logger.addHandler(file_handler)


def build_parser() -> argparse.ArgumentParser:
    """Build and return the CLI argument parser.

    Returns:
        Configured ``argparse.ArgumentParser`` supporting all 5 pipeline stages,
        mutually exclusive relative/explicit start date filters, checkpoint reset,
        and log verbosity controls.
    """
    epilog = (
        "Examples:\n"
        "  python -m air_data --config configs/general_config.toml\n"
        "  python -m air_data --config configs/general_config.toml --months 3\n"
        "  python -m air_data --config configs/general_config.toml --stage extract-list --reset-checkpoint\n"
        "  python -m air_data --config configs/general_config.toml --stage enrich-weather\n"
        "  python -m air_data --config configs/general_config.toml "
        "--datetime-from 2025-01-01T00:00:00Z --datetime-to 2025-01-31T23:59:59Z"
    )
    parser = argparse.ArgumentParser(
        prog="python -m air_data",
        description=(
            "Run the reproducible 5-stage OpenAQ air-quality and Open-Meteo "
            "ERA5 meteorological ETL pipeline defined by a TOML configuration."
        ),
        epilog=epilog,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--config",
        type=Path,
        required=True,
        help="Path to the pipeline TOML configuration file (e.g., configs/general_config.toml).",
    )
    parser.add_argument(
        "--stage",
        default="all",
        choices=STAGES,
        help="Pipeline stage to execute (default: all).",
    )

    start_group = parser.add_mutually_exclusive_group()
    start_group.add_argument(
        "--months",
        type=int,
        default=None,
        help="Extract measurements starting from N configured months before now.",
    )
    start_group.add_argument(
        "--years",
        type=int,
        default=None,
        help="Extract measurements starting from N configured years before now.",
    )
    start_group.add_argument(
        "--datetime-from",
        type=str,
        default=None,
        help="Inclusive UTC ISO start timestamp (e.g., 2025-01-01T00:00:00Z).",
    )

    parser.add_argument(
        "--datetime-to",
        type=str,
        default=None,
        help="Inclusive UTC ISO end timestamp (e.g., 2025-12-31T23:59:59Z).",
    )
    parser.add_argument(
        "--reset-checkpoint",
        action="store_true",
        help="Reset checkpoint indices before executing the selected stage.",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=LOG_LEVELS,
        help="Logging verbosity (default: INFO).",
    )
    return parser


def _default_openaq_client_factory(
    config: PipelineConfig, startup: StartupInputs
) -> OpenAQClient:
    """Construct the standard-library OpenAQ HTTPS client from config and credentials."""
    return OpenAQClient(
        api_key=startup.api_key,
        host=config.openaq.api_host,
        timeout_seconds=config.openaq.timeout_seconds,
    )


def _default_weather_client_factory(config: PipelineConfig) -> OpenMeteoClient:
    """Construct the standard-library Open-Meteo HTTPS client from config."""
    return OpenMeteoClient(
        host=config.weather.api_host,
        api_path=config.weather.api_path,
        timeout_seconds=config.weather.timeout_seconds,
        max_retries=config.weather.max_retries,
        retry_backoff_seconds=config.weather.retry_backoff_seconds,
    )


@contextmanager
def _managed_client(client: Any) -> Iterator[Any]:
    """Use ``client`` as a context manager when supported, otherwise yield as-is."""
    if hasattr(client, "__enter__") and hasattr(client, "__exit__"):
        with client as active_client:
            yield active_client
    else:
        yield client


def _resolve_date_bounds(
    args: argparse.Namespace, config: PipelineConfig
) -> tuple[str | None, str | None]:
    """Resolve and validate optional ``datetime_from`` and ``datetime_to`` filters."""
    datetime_from: str | None
    if args.months is not None or args.years is not None:
        datetime_from = compute_relative_start_iso(
            now_utc=datetime.now(timezone.utc),
            months=args.months,
            years=args.years,
            days_per_month=config.openaq.days_per_month,
            days_per_year=config.openaq.days_per_year,
        )
    elif args.datetime_from is not None:
        cleaned_from = args.datetime_from.strip()
        if not cleaned_from or parse_utc_timestamp(cleaned_from) is None:
            raise ValueError(
                f"Invalid --datetime-from ISO timestamp: {args.datetime_from!r}"
            )
        datetime_from = cleaned_from
    else:
        datetime_from = None

    datetime_to: str | None = None
    if args.datetime_to is not None:
        cleaned_to = args.datetime_to.strip()
        if not cleaned_to or parse_utc_timestamp(cleaned_to) is None:
            raise ValueError(
                f"Invalid --datetime-to ISO timestamp: {args.datetime_to!r}"
            )
        datetime_to = cleaned_to

    if datetime_from is not None and datetime_to is not None:
        from_dt = parse_utc_timestamp(datetime_from)
        to_dt = parse_utc_timestamp(datetime_to)
        if from_dt is not None and to_dt is not None and from_dt > to_dt:
            raise ValueError(
                f"--datetime-from ({datetime_from}) must be <= --datetime-to ({datetime_to})."
            )

    return datetime_from, datetime_to


def run_pipeline(
    config: PipelineConfig,
    startup: StartupInputs,
    *,
    stage: str,
    datetime_from: str | None,
    datetime_to: str | None,
    reset_checkpoint: bool,
    openaq_client_factory: (
        Callable[[PipelineConfig, StartupInputs], OpenAQClientProtocol] | None
    ) = None,
    weather_client_factory: (
        Callable[[PipelineConfig], WeatherClientProtocol] | None
    ) = None,
) -> Path:
    """Execute one or all pipeline stages and write a resolved configuration snapshot.

    Args:
        config: Validated immutable ``PipelineConfig`` instance.
        startup: Validated ``StartupInputs`` containing API key and station IDs.
        stage: Target stage name in ``STAGES``.
        datetime_from: Optional inclusive UTC ISO start filter.
        datetime_to: Optional inclusive UTC ISO end filter.
        reset_checkpoint: Whether to reset checkpoint indices prior to execution.
        openaq_client_factory: Optional factory returning an ``OpenAQClientProtocol``.
        weather_client_factory: Optional factory returning a ``WeatherClientProtocol``.

    Returns:
        Path to the written non-secret ``resolved_config.json`` snapshot.

    Raises:
        ValueError: If ``stage`` is invalid or stage inputs are malformed.
        FileNotFoundError: If a required upstream stage CSV is missing.
        OpenAQError: On unrecoverable OpenAQ API or network errors.
        OpenMeteoError: On unrecoverable Open-Meteo API or network errors.
    """
    if stage not in STAGES:
        allowed = ", ".join(STAGES)
        raise ValueError(f"Unsupported stage {stage!r}; expected one of: {allowed}")

    aq_factory = (
        openaq_client_factory
        if openaq_client_factory is not None
        else _default_openaq_client_factory
    )
    meteo_factory = (
        weather_client_factory
        if weather_client_factory is not None
        else _default_weather_client_factory
    )

    config.paths.output_dir.mkdir(parents=True, exist_ok=True)
    checkpoint = CheckpointManager(config.paths.checkpoint_file)
    if reset_checkpoint:
        logger.info("Resetting checkpoint state as requested.")
        checkpoint.reset_all()

    weather_units: dict[str, str] | None = None
    try:
        if stage in ("all", "extract-list", "extract-values"):
            with _managed_client(aq_factory(config, startup)) as aq_client:
                if stage in ("all", "extract-list"):
                    extract_sensor_list(
                        config,
                        checkpoint,
                        aq_client,
                        startup.station_ids,
                        datetime_from=datetime_from,
                        datetime_to=datetime_to,
                    )
                if stage in ("all", "extract-values"):
                    extract_sensor_values(
                        config,
                        checkpoint,
                        aq_client,
                        datetime_from=datetime_from,
                        datetime_to=datetime_to,
                    )

        if stage in ("all", "convert-wide"):
            convert_sensor_values_to_wide(config)

        if stage in ("all", "collapse-wide"):
            collapse_sensor_values_wide(config)

        if stage in ("all", "enrich-weather"):
            with _managed_client(meteo_factory(config)) as weather_client:
                weather_units = enrich_with_weather(config, checkpoint, weather_client)
    except KeyboardInterrupt:
        checkpoint.save()
        raise

    return write_config_snapshot(
        config,
        stage=stage,
        datetime_from=datetime_from,
        datetime_to=datetime_to,
        weather_units=weather_units,
    )


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entry point. Runs strict startup preflight before executing the pipeline.

    Args:
        argv: Optional argument list (defaults to ``sys.argv[1:]``).

    Returns:
        Process exit code (``0`` on success, ``130`` on ``KeyboardInterrupt``).

    Raises:
        SystemExit: With ``"error: <message>"`` on configuration, validation,
            I/O, or API client failures.
    """
    parser = build_parser()
    args = parser.parse_args(argv)
    configure_logging(args.log_level)

    start_monotonic = time.monotonic()
    try:
        logger.debug("Loading configuration from %s", args.config)
        config = load_config(args.config)
        startup = validate_startup_inputs(config)
        datetime_from, datetime_to = _resolve_date_bounds(args, config)

        configure_logging(args.log_level, log_file=config.paths.log_file)
        logger.info(
            "Starting air-data pipeline (stage=%s, stations=%d)",
            args.stage,
            len(startup.station_ids),
        )
        if datetime_from is not None:
            logger.info("Date filter datetime_from=%s", datetime_from)
        if datetime_to is not None:
            logger.info("Date filter datetime_to=%s", datetime_to)

        snapshot_path = run_pipeline(
            config,
            startup,
            stage=args.stage,
            datetime_from=datetime_from,
            datetime_to=datetime_to,
            reset_checkpoint=args.reset_checkpoint,
        )
        elapsed = time.monotonic() - start_monotonic
        logger.info(
            "Pipeline completed in %.2fs (snapshot=%s)",
            elapsed,
            snapshot_path,
        )
        return 0
    except KeyboardInterrupt:
        logger.warning("Pipeline interrupted by user; checkpoint saved.")
        return 130
    except (OSError, ValueError, OpenAQError, OpenMeteoError) as exc:
        logger.error("Execution aborted: %s", exc)
        raise SystemExit(f"error: {exc}") from exc
    finally:
        _remove_managed_handlers(file_only=True)
