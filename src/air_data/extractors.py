"""Stage 1 and Stage 2 OpenAQ data extractors.

Extracts station/sensor metadata into ``sensor_list.csv`` (Stage 1) and
paginated sensor measurement time series into ``sensor_values.csv`` (Stage 2)
with atomic checkpoint persistence and UTF-8 BOM-safe CSV handling.

CSV Schemas:
    - Stage 1 (``sensor_list.csv``): ``station_id``, ``station_name``,
      ``station_longitude`` (WGS84 degrees), ``station_latitude`` (WGS84 degrees),
      ``sensor_id``, ``sensor_pollutant``, ``sensor_unit``.
    - Stage 2 (``sensor_values.csv``): Stage 1 columns plus ``sensor_value``
      (numeric measurement in ``sensor_unit``) and ``sensor_timestamp``
      (UTC ISO ``YYYY-MM-DDTHH:MM:SS`` without trailing ``Z``).
"""

from __future__ import annotations

import csv
import logging
import math
import time
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

from air_data.config import PipelineConfig
from air_data.models import OpenAQClientProtocol
from air_data.state import CheckpointManager
from air_data.time_utils import format_utc_iso, parse_utc_timestamp

logger = logging.getLogger(__name__)

SENSOR_LIST_COLUMNS: tuple[str, ...] = (
    "station_id",
    "station_name",
    "station_longitude",
    "station_latitude",
    "sensor_id",
    "sensor_pollutant",
    "sensor_unit",
)

SENSOR_VALUES_COLUMNS: tuple[str, ...] = (
    *SENSOR_LIST_COLUMNS,
    "sensor_value",
    "sensor_timestamp",
)


def _append_encoding(csv_encoding: str) -> str:
    """Return an append-safe encoding that avoids writing duplicate UTF-8 BOMs."""
    if csv_encoding.lower().replace("_", "-") == "utf-8-sig":
        return "utf-8"
    return csv_encoding


def _parse_finite_coord(raw_lon: Any, raw_lat: Any) -> tuple[float, float] | None:
    """Parse a longitude/latitude pair into finite floats, rejecting booleans."""
    if raw_lon is None or raw_lat is None:
        return None
    if isinstance(raw_lon, bool) or isinstance(raw_lat, bool):
        return None
    try:
        lon = float(raw_lon)
        lat = float(raw_lat)
    except (TypeError, ValueError):
        return None
    if not (math.isfinite(lon) and math.isfinite(lat)):
        return None
    return lon, lat


def _extract_found_count(meta: Mapping[str, Any]) -> int | None:
    """Parse numeric ``found`` total from OpenAQ metadata, or ``None`` if non-numeric."""
    raw_found = meta.get("found")
    if raw_found is None and isinstance(meta.get("meta"), Mapping):
        raw_found = meta["meta"].get("found")

    if isinstance(raw_found, bool) or raw_found is None:
        return None
    if isinstance(raw_found, int):
        return raw_found
    if isinstance(raw_found, str):
        stripped = raw_found.strip()
        if stripped.isdigit():
            return int(stripped)
    return None


def _format_measurement_timestamp(item: Mapping[str, Any]) -> str:
    """Extract and normalize a measurement's UTC timestamp to ``YYYY-MM-DDTHH:MM:SS``."""
    period = item.get("period")
    if not isinstance(period, Mapping):
        return ""
    dt_from = period.get("datetimeFrom")
    if not isinstance(dt_from, Mapping):
        return ""
    raw_utc = dt_from.get("utc")
    if not isinstance(raw_utc, str) or not raw_utc.strip():
        return ""

    parsed = parse_utc_timestamp(raw_utc)
    if parsed is not None:
        return format_utc_iso(parsed)

    cleaned = raw_utc.strip()
    return cleaned[:-1] if cleaned.endswith("Z") else cleaned


def _write_csv_header(path: Path, columns: Sequence[str], encoding: str) -> None:
    """Create parent directories and write the CSV header row using ``encoding``."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding=encoding) as handle:
        writer = csv.writer(handle)
        writer.writerow(columns)


def _append_csv_rows(
    path: Path, rows: Sequence[Sequence[Any]], encoding: str
) -> None:
    """Append data rows to an existing CSV file without emitting a duplicate BOM."""
    if not rows:
        return
    with open(path, "a", newline="", encoding=_append_encoding(encoding)) as handle:
        writer = csv.writer(handle)
        writer.writerows(rows)


def estimate_station_minutes(
    location_payload: Mapping[str, Any],
    *,
    request_delay_seconds: float,
    page_limit: int,
    datetime_from: str | None = None,
    datetime_to: str | None = None,
) -> float:
    """Estimate Stage 2 extraction runtime in minutes from an already-fetched station payload.

    Assumes roughly one measurement record per hour between the station's
    effective start and end UTC bounds and converts total estimated pages into
    minutes using the configured request delay and page limit.

    Args:
        location_payload: OpenAQ location dictionary returned by ``get_location``.
        request_delay_seconds: Configured delay in seconds between OpenAQ calls (``>= 0``).
        page_limit: Configured maximum records per OpenAQ measurements page (``> 0``).
        datetime_from: Optional inclusive UTC ISO start filter.
        datetime_to: Optional inclusive UTC ISO end filter.

    Returns:
        Estimated extraction duration in minutes, or ``0.0`` if timestamp
        bounds are unavailable or unparseable.

    Raises:
        ValueError: If ``page_limit <= 0`` or ``request_delay_seconds < 0``.
    """
    if page_limit <= 0:
        raise ValueError(f"page_limit must be > 0, got {page_limit}.")
    if request_delay_seconds < 0:
        raise ValueError(
            f"request_delay_seconds must be >= 0, got {request_delay_seconds}."
        )

    first_obj = location_payload.get("datetimeFirst")
    last_obj = location_payload.get("datetimeLast")
    first_raw = first_obj.get("utc") if isinstance(first_obj, Mapping) else None
    last_raw = last_obj.get("utc") if isinstance(last_obj, Mapping) else None

    if not isinstance(first_raw, str) or not isinstance(last_raw, str):
        return 0.0

    first_dt = parse_utc_timestamp(first_raw)
    last_dt = parse_utc_timestamp(last_raw)
    if first_dt is None or last_dt is None:
        return 0.0

    if datetime_from:
        filter_from = parse_utc_timestamp(datetime_from)
        if filter_from is not None and filter_from > first_dt:
            first_dt = filter_from

    if datetime_to:
        filter_to = parse_utc_timestamp(datetime_to)
        if filter_to is not None and filter_to < last_dt:
            last_dt = filter_to

    if last_dt <= first_dt:
        hours_diff = 1.0
    else:
        hours_diff = (last_dt - first_dt).total_seconds() / 3600.0

    pages = max(1.0, hours_diff / float(page_limit))
    return (pages * request_delay_seconds) / 60.0


def extract_coordinates(
    location_payload: Mapping[str, Any],
) -> tuple[float | str, float | str]:
    """Extract station ``(longitude, latitude)`` in WGS84 decimal degrees.

    Prefers ``location_payload["coordinates"]`` (``longitude`` and ``latitude``)
    and falls back to ``location_payload["bounds"][0:2]`` when coordinates are
    absent or invalid. Validates only that coordinates are non-boolean finite
    numbers via ``math.isfinite`` without clamping to WGS84
    ``[-180, 180]`` / ``[-90, 90]`` bounds (Stage 5 enforces strict WGS84 range
    checks).

    Args:
        location_payload: OpenAQ location payload dictionary.

    Returns:
        Tuple of ``(longitude, latitude)`` as finite floats, or ``("", "")``
        when neither ``coordinates`` nor ``bounds`` provides valid numbers.
    """
    coords = location_payload.get("coordinates")
    if isinstance(coords, Mapping):
        parsed = _parse_finite_coord(coords.get("longitude"), coords.get("latitude"))
        if parsed is not None:
            return parsed

    bounds = location_payload.get("bounds")
    if isinstance(bounds, Sequence) and not isinstance(bounds, (str, bytes)):
        if len(bounds) >= 2:
            parsed = _parse_finite_coord(bounds[0], bounds[1])
            if parsed is not None:
                return parsed

    return "", ""


def extract_sensor_list(
    config: PipelineConfig,
    checkpoint: CheckpointManager,
    client: OpenAQClientProtocol,
    station_ids: Sequence[str],
    *,
    datetime_from: str | None = None,
    datetime_to: str | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> float:
    """Stage 1: Extract station metadata and sensor definitions into ``sensor_list.csv``.

    Overwrites ``sensor_list.csv`` with a fresh header (including UTF-8 BOM when
    ``config.transform.csv_encoding`` is ``utf-8-sig``) on a fresh run
    (``station_idx == 0``) or when the CSV does not yet exist; on resume
    (``station_idx > 0`` and existing file), appends station rows without
    emitting a duplicate UTF-8 BOM. Queries ``client.get_location(station_id)``
    once per pending station, computes runtime estimates from the fetched
    payload, appends sensor rows, and updates ``checkpoint.state.station_idx``
    atomically after each station. API exceptions propagate untouched so failed
    stations are retried on resume.

    Args:
        config: Resolved ``PipelineConfig`` instance.
        checkpoint: Checkpoint manager tracking ``station_idx``.
        client: OpenAQ client satisfying ``OpenAQClientProtocol``.
        station_ids: Ordered sequence of target OpenAQ station IDs.
        datetime_from: Optional UTC ISO start bound used for runtime estimation.
        datetime_to: Optional UTC ISO end bound used for runtime estimation.
        sleep_fn: Sleep function injected for rate-limit delays between calls.

    Returns:
        Total estimated Stage 2 runtime in minutes across stations processed in
        this invocation.

    Raises:
        OpenAQError: If OpenAQ API requests or network calls fail (propagated
            without advancing ``station_idx`` past the failed station).
        OSError: If writing ``sensor_list.csv`` or persisting the checkpoint
            fails.
    """
    start_idx = checkpoint.state.station_idx
    if start_idx >= len(station_ids):
        logger.info(
            "Stage 1 skipped: all %d station(s) already extracted (station_idx=%d).",
            len(station_ids),
            start_idx,
        )
        return 0.0

    csv_path = config.paths.sensor_list_file
    if not csv_path.exists() or start_idx == 0:
        _write_csv_header(csv_path, SENSOR_LIST_COLUMNS, config.transform.csv_encoding)
        logger.info("Initialized Stage 1 CSV header at %s", csv_path)

    total_est_minutes = 0.0
    delay = config.openaq.request_delay_seconds

    for idx in range(start_idx, len(station_ids)):
        station_id = station_ids[idx]
        logger.info(
            "Stage 1: processing station %d/%d (ID: %s)",
            idx + 1,
            len(station_ids),
            station_id,
        )

        location_payload = client.get_location(station_id)
        est_minutes = estimate_station_minutes(
            location_payload,
            request_delay_seconds=delay,
            page_limit=config.openaq.page_limit,
            datetime_from=datetime_from,
            datetime_to=datetime_to,
        )
        total_est_minutes += est_minutes

        raw_name = location_payload.get("name")
        station_name = "" if raw_name is None else str(raw_name)
        raw_locality = location_payload.get("locality")
        locality = "" if raw_locality is None else str(raw_locality)
        station_lon, station_lat = extract_coordinates(location_payload)

        sensors = location_payload.get("sensors")
        sensor_list = sensors if isinstance(sensors, Sequence) else ()
        rows_to_write: list[list[Any]] = []
        for sensor in sensor_list:
            if not isinstance(sensor, Mapping):
                continue
            param = sensor.get("parameter")
            param_map = param if isinstance(param, Mapping) else {}
            sensor_id = sensor.get("id")
            pollutant = param_map.get("name")
            unit = param_map.get("units")
            rows_to_write.append(
                [
                    station_id,
                    station_name,
                    station_lon,
                    station_lat,
                    "" if sensor_id is None else sensor_id,
                    "" if pollutant is None else pollutant,
                    "" if unit is None else unit,
                ]
            )

        _append_csv_rows(csv_path, rows_to_write, config.transform.csv_encoding)
        checkpoint.update_station(idx + 1)
        logger.info(
            "Stage 1: saved %d sensor(s) for %s (%s); est. %.2f min(s)",
            len(rows_to_write),
            station_name or station_id,
            locality or "unknown locality",
            est_minutes,
        )

        if delay > 0.0:
            sleep_fn(delay)

    logger.info(
        "Stage 1 complete. Total estimated Stage 2 time: %.2f minute(s).",
        total_est_minutes,
    )
    return total_est_minutes


def _load_sensor_rows(sensor_list_path: Path, encoding: str) -> list[dict[str, str]]:
    """Read ``sensor_list.csv`` via ``csv.DictReader`` and validate required columns."""
    if not sensor_list_path.is_file():
        raise FileNotFoundError(
            f"Required Stage 1 output not found at {sensor_list_path}. "
            "Run Stage 1 (extract-list) first."
        )

    with open(sensor_list_path, "r", newline="", encoding=encoding) as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames is None:
            return []
        missing_cols = [
            col for col in SENSOR_LIST_COLUMNS if col not in reader.fieldnames
        ]
        if missing_cols:
            raise ValueError(
                f"Sensor list CSV {sensor_list_path} is missing required columns: {missing_cols}."
            )
        rows: list[dict[str, str]] = []
        for row in reader:
            if any((val or "").strip() for val in row.values()):
                rows.append({col: row.get(col, "") or "" for col in SENSOR_LIST_COLUMNS})
        return rows


def extract_sensor_values(
    config: PipelineConfig,
    checkpoint: CheckpointManager,
    client: OpenAQClientProtocol,
    *,
    datetime_from: str | None = None,
    datetime_to: str | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> None:
    """Stage 2: Extract paginated sensor measurements into ``sensor_values.csv``.

    Reads ``sensor_list.csv`` using BOM-safe ``csv.DictReader``. Overwrites
    ``sensor_values.csv`` with a fresh header (including UTF-8 BOM when
    ``config.transform.csv_encoding`` is ``utf-8-sig``) on a fresh run
    (``sensor_idx == 0`` and ``page_idx == 1``) or when the CSV does not yet
    exist; on resume, preserves existing rows and appends new measurement rows
    using BOM-free encoding. Paginates up to
    ``config.openaq.max_pages_per_sensor`` inclusive and lets API errors
    propagate without advancing past the failed page.

    Args:
        config: Resolved ``PipelineConfig`` instance.
        checkpoint: Checkpoint manager tracking ``sensor_idx`` and ``page_idx``.
        client: OpenAQ client satisfying ``OpenAQClientProtocol``.
        datetime_from: Optional inclusive UTC ISO start bound passed to OpenAQ.
        datetime_to: Optional inclusive UTC ISO end bound passed to OpenAQ.
        sleep_fn: Sleep function injected for rate-limit delays between calls.

    Raises:
        FileNotFoundError: If ``sensor_list.csv`` does not exist.
        ValueError: If ``sensor_list.csv`` lacks required Stage 1 columns.
        OpenAQError: If OpenAQ API requests or network calls fail (propagated
            without advancing the checkpoint past the failed page).
        OSError: If reading ``sensor_list.csv``, writing ``sensor_values.csv``,
            or persisting the checkpoint fails.
    """
    sensor_rows = _load_sensor_rows(
        config.paths.sensor_list_file, config.transform.csv_encoding
    )
    if not sensor_rows:
        logger.warning(
            "Stage 2 skipped: no sensor rows found in %s.",
            config.paths.sensor_list_file,
        )
        return

    start_sensor_idx = checkpoint.state.sensor_idx
    start_page_idx = checkpoint.state.page_idx
    if start_sensor_idx >= len(sensor_rows):
        logger.info(
            "Stage 2 skipped: all %d sensor(s) already extracted (sensor_idx=%d).",
            len(sensor_rows),
            start_sensor_idx,
        )
        return

    csv_path = config.paths.sensor_values_file
    if not csv_path.exists() or (start_sensor_idx == 0 and start_page_idx == 1):
        _write_csv_header(csv_path, SENSOR_VALUES_COLUMNS, config.transform.csv_encoding)
        logger.info("Initialized Stage 2 CSV header at %s", csv_path)

    page_limit = config.openaq.page_limit
    max_pages = config.openaq.max_pages_per_sensor
    delay = config.openaq.request_delay_seconds

    for idx in range(start_sensor_idx, len(sensor_rows)):
        sensor_row = sensor_rows[idx]
        sensor_id = sensor_row["sensor_id"]
        pollutant = sensor_row["sensor_pollutant"]
        base_values = [sensor_row[col] for col in SENSOR_LIST_COLUMNS]
        first_page = start_page_idx if idx == start_sensor_idx else 1

        if first_page > max_pages:
            logger.warning(
                "Stage 2: checkpoint page_idx=%d exceeds max_pages_per_sensor=%d for sensor %s; advancing.",
                first_page,
                max_pages,
                sensor_id,
            )
            checkpoint.update_sensor(idx + 1, page_idx=1)
            continue

        for page in range(first_page, max_pages + 1):
            logger.info(
                "Stage 2: sensor %d/%d (%s ID=%s) page %d",
                idx + 1,
                len(sensor_rows),
                pollutant,
                sensor_id,
                page,
            )

            meta, results = client.get_sensor_measurements(
                sensor_id,
                page=page,
                limit=page_limit,
                datetime_from=datetime_from,
                datetime_to=datetime_to,
            )

            if not results:
                logger.info(
                    "Stage 2: empty page %d for sensor %s; sensor complete.",
                    page,
                    sensor_id,
                )
                break

            rows_to_write: list[list[Any]] = []
            for item in results:
                if not isinstance(item, Mapping):
                    continue
                raw_val = item.get("value")
                val_cell = "" if raw_val is None else raw_val
                ts_cell = _format_measurement_timestamp(item)
                rows_to_write.append([*base_values, val_cell, ts_cell])

            _append_csv_rows(csv_path, rows_to_write, config.transform.csv_encoding)

            numeric_found = _extract_found_count(meta)
            reached_end = len(results) < page_limit or (
                numeric_found is not None and numeric_found <= page * page_limit
            )

            if reached_end:
                logger.info(
                    "Stage 2: reached final page %d for sensor %s (rows=%d, found=%s).",
                    page,
                    sensor_id,
                    len(results),
                    numeric_found,
                )
                break

            checkpoint.update_page(page + 1)
            if page == max_pages:
                logger.warning(
                    "Stage 2: reached max_pages_per_sensor (%d) for sensor %s; advancing.",
                    max_pages,
                    sensor_id,
                )
            elif delay > 0.0:
                sleep_fn(delay)

        checkpoint.update_sensor(idx + 1, page_idx=1)
        if delay > 0.0 and idx + 1 < len(sensor_rows):
            sleep_fn(delay)

    logger.info("Stage 2 completed successfully.")
