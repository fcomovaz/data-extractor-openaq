"""Stage 5 hourly ERA5 meteorological enrichment via Open-Meteo.

Reads the Stage 4 collapsed hourly CSV (``sensor_values_collapsed.csv``)
without modifying it, partitions rows deterministically by station, splits
multi-year station spans into bounded UTC date chunks, queries an injected
``WeatherClientProtocol`` implementation, left-joins hourly weather records
onto ``(station_id, floored_utc_hour)``, and appends station-by-station to
``sensor_values_enriched.csv`` with atomic ``weather_station_idx`` checkpoints.

Stage 5 output columns equal Stage 4 columns followed by
``weather.hourly_variables`` in configured TOML order. Missing or lagged ERA5
values (``null``) and stations with invalid WGS84 coordinates or timestamps
produce empty strings ``""`` for meteorological columns.
"""

from __future__ import annotations

import codecs
import csv
import logging
import math
import time
from collections.abc import Callable, Mapping, Sequence
from datetime import date, timedelta
from pathlib import Path

from air_data.config import PipelineConfig
from air_data.models import StationDateSpan, WeatherClientProtocol
from air_data.state import CheckpointManager
from air_data.time_utils import floor_to_hour, format_utc_iso, parse_utc_timestamp

logger = logging.getLogger(__name__)

_REQUIRED_COLLAPSED_COLUMNS: tuple[str, ...] = (
    "station_id",
    "station_latitude",
    "station_longitude",
    "sensor_timestamp",
)
_MIN_LATITUDE = -90.0
_MAX_LATITUDE = 90.0
_MIN_LONGITUDE = -180.0
_MAX_LONGITUDE = 180.0


def chunk_date_range(
    start_date: date, end_date: date, chunk_days: int
) -> list[tuple[date, date]]:
    """Split an inclusive date span into contiguous non-overlapping chunks.

    Args:
        start_date: Inclusive UTC start date.
        end_date: Inclusive UTC end date.
        chunk_days: Maximum inclusive days per returned chunk (must be ``> 0``).

    Returns:
        Ordered list of ``(chunk_start, chunk_end)`` inclusive date tuples
        covering ``[start_date, end_date]`` without gaps or overlaps.

    Raises:
        ValueError: If ``chunk_days <= 0`` or ``start_date > end_date``.
    """
    if chunk_days <= 0:
        raise ValueError(f"chunk_days must be > 0, got {chunk_days}.")
    if start_date > end_date:
        raise ValueError(
            f"start_date ({start_date.isoformat()}) must be <= end_date ({end_date.isoformat()})."
        )

    chunks: list[tuple[date, date]] = []
    cursor = start_date
    step = timedelta(days=chunk_days - 1)
    one_day = timedelta(days=1)

    while cursor <= end_date:
        chunk_end = min(end_date, cursor + step)
        chunks.append((cursor, chunk_end))
        cursor = chunk_end + one_day

    return chunks


def group_rows_by_station(
    rows: Sequence[Mapping[str, str]],
) -> dict[str, list[dict[str, str]]]:
    """Group CSV row mappings by ``station_id`` in deterministic sorted order.

    Args:
        rows: Sequence of Stage 4 row mappings containing ``"station_id"``.

    Returns:
        Dictionary keyed by ``station_id`` sorted lexicographically, with each
        value containing shallow copies of that station's rows in input order.

    Raises:
        ValueError: If any row does not contain a ``"station_id"`` key.
    """
    grouped: dict[str, list[dict[str, str]]] = {}
    for row in rows:
        if "station_id" not in row:
            raise ValueError("Row missing required 'station_id' column.")
        station_id = str(row["station_id"]).strip()
        grouped.setdefault(station_id, []).append(dict(row))

    return {station_id: grouped[station_id] for station_id in sorted(grouped)}


def _parse_coordinate(
    raw_value: object, *, min_value: float, max_value: float
) -> float | None:
    """Parse and bounds-check a finite WGS84 decimal coordinate."""
    if raw_value is None or isinstance(raw_value, bool):
        return None
    text = str(raw_value).strip()
    if not text:
        return None
    try:
        numeric = float(text)
    except ValueError:
        return None
    if not math.isfinite(numeric) or numeric < min_value or numeric > max_value:
        return None
    return numeric


def _extract_station_coordinates(
    station_id: str, rows: Sequence[Mapping[str, str]]
) -> tuple[float, float] | None:
    """Extract and validate a station's WGS84 ``(latitude, longitude)`` pair."""
    coords: tuple[float, float] | None = None
    for row in rows:
        raw_lat = row.get("station_latitude")
        raw_lon = row.get("station_longitude")
        lat_blank = raw_lat is None or str(raw_lat).strip() == ""
        lon_blank = raw_lon is None or str(raw_lon).strip() == ""
        if lat_blank and lon_blank:
            continue

        latitude = _parse_coordinate(
            raw_lat, min_value=_MIN_LATITUDE, max_value=_MAX_LATITUDE
        )
        longitude = _parse_coordinate(
            raw_lon, min_value=_MIN_LONGITUDE, max_value=_MAX_LONGITUDE
        )
        if latitude is None or longitude is None:
            logger.warning(
                "Station %s has invalid coordinates (lat=%r, lon=%r); skipping weather lookup.",
                station_id,
                raw_lat,
                raw_lon,
            )
            return None
        if coords is None:
            coords = (latitude, longitude)

    if coords is None:
        logger.warning(
            "Station %s has missing coordinates; skipping weather lookup.",
            station_id,
        )
    return coords


def compute_station_date_span(
    station_id: str, rows: Sequence[Mapping[str, str]]
) -> StationDateSpan | None:
    """Compute validated coordinates and inclusive UTC date bounds for a station.

    Coordinate extraction skips rows where both ``station_latitude`` and
    ``station_longitude`` are blank, selects ``(latitude, longitude)`` from the
    first valid non-blank row, and rejects the station (returning ``None``) if
    any non-blank row contains invalid or out-of-range WGS84 coordinates.

    Args:
        station_id: OpenAQ station identifier.
        rows: Station observation rows containing ``station_latitude``,
            ``station_longitude`` (WGS84 decimal degrees), and
            ``sensor_timestamp`` (UTC ISO timestamp).

    Returns:
        Validated ``StationDateSpan`` with inclusive UTC ``start_date`` and
        ``end_date``, or ``None`` (logging a warning) when rows are empty,
        coordinates are missing/invalid/out of WGS84 bounds, or no valid UTC
        timestamps are present.
    """
    if not rows:
        logger.warning(
            "Station %s has no observation rows; skipping weather lookup.",
            station_id,
        )
        return None

    coords = _extract_station_coordinates(station_id, rows)
    if coords is None:
        return None
    latitude, longitude = coords

    utc_dates: list[date] = []
    for row in rows:
        raw_ts = row.get("sensor_timestamp") or ""
        parsed_dt = parse_utc_timestamp(raw_ts)
        if parsed_dt is None:
            logger.warning(
                "Station %s has invalid timestamp %r; skipping row for date span.",
                station_id,
                raw_ts,
            )
            continue
        utc_dates.append(parsed_dt.date())

    if not utc_dates:
        logger.warning(
            "Station %s has no valid UTC timestamps; skipping weather lookup.",
            station_id,
        )
        return None

    return StationDateSpan(
        station_id=station_id,
        latitude=latitude,
        longitude=longitude,
        start_date=min(utc_dates),
        end_date=max(utc_dates),
    )


def _format_weather_value(value: float | int | None) -> str:
    """Format a meteorological value for CSV output, mapping missing/null to ``""``."""
    if value is None or isinstance(value, bool):
        return ""
    if isinstance(value, float) and not math.isfinite(value):
        return ""
    return str(value)


def merge_weather_into_station_rows(
    rows: Sequence[Mapping[str, str]],
    weather_by_hour: Mapping[str, Mapping[str, float | None]],
    hourly_variables: Sequence[str],
) -> list[dict[str, str]]:
    """Left-join hourly Open-Meteo records onto one station's observation rows.

    Each row's ``sensor_timestamp`` is parsed as UTC and floored to its hour
    (``YYYY-MM-DDTHH:00:00``) before looking up meteorological values. Appended
    values retain the physical units returned by Open-Meteo ``hourly_units``
    (governed by ``wind_speed_unit`` and recorded in ``resolved_config.json``
    under ``weather_units``) without unit conversion. Missing hours, unmapped
    variables, and ``None`` (lagged ERA5 ``null``) values are serialized as
    empty strings ``""``.

    Args:
        rows: Station rows from Stage 4 ``sensor_values_collapsed.csv``.
        weather_by_hour: Mapping from ``YYYY-MM-DDTHH:00:00`` UTC hour strings
            to variable-value mappings.
        hourly_variables: Ordered meteorological variable column names to append.

    Returns:
        New list of row dictionaries containing all original columns plus each
        column in ``hourly_variables``.
    """
    merged_rows: list[dict[str, str]] = []
    for row in rows:
        enriched = dict(row)
        raw_ts = enriched.get("sensor_timestamp") or ""
        parsed_dt = parse_utc_timestamp(raw_ts)
        hour_record: Mapping[str, float | None] = {}
        if parsed_dt is not None:
            hour_key = format_utc_iso(floor_to_hour(parsed_dt))
            hour_record = weather_by_hour.get(hour_key, {})

        for variable in hourly_variables:
            enriched[variable] = _format_weather_value(hour_record.get(variable))

        merged_rows.append(enriched)

    return merged_rows


def _append_encoding(csv_encoding: str) -> str:
    """Return an append-safe codec that will not emit an interior UTF-8 BOM."""
    if codecs.lookup(csv_encoding).name == "utf-8-sig":
        return "utf-8"
    return csv_encoding


def _read_collapsed_csv(
    collapsed_path: Path, *, encoding: str
) -> tuple[list[str], list[dict[str, str]]]:
    """Read and validate Stage 4 collapsed CSV headers and rows without modifying it."""
    if not collapsed_path.is_file():
        raise FileNotFoundError(
            f"Collapsed sensor CSV not found at {collapsed_path}. "
            "Run Stage 4 (collapse-wide) before Stage 5 (enrich-weather)."
        )

    with open(collapsed_path, mode="r", encoding=encoding, newline="") as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames is None:
            raise ValueError(
                f"Collapsed sensor CSV is empty (missing header): {collapsed_path}"
            )
        fieldnames = list(reader.fieldnames)
        missing_columns = [
            col for col in _REQUIRED_COLLAPSED_COLUMNS if col not in fieldnames
        ]
        if missing_columns:
            missing_str = ", ".join(missing_columns)
            raise ValueError(
                f"Collapsed sensor CSV {collapsed_path} missing required column(s): {missing_str}"
            )

        rows: list[dict[str, str]] = []
        for line_number, row in enumerate(reader, start=2):
            if None in row:
                raise ValueError(
                    f"Malformed row at line {line_number} in {collapsed_path}: "
                    "more columns than header."
                )
            rows.append(dict(row))

    return fieldnames, rows


def _fetch_station_weather(
    span: StationDateSpan,
    config: PipelineConfig,
    weather_client: WeatherClientProtocol,
    *,
    sleep_fn: Callable[[float], None],
    has_made_request: bool,
) -> tuple[dict[str, dict[str, float | None]], dict[str, str], bool]:
    """Fetch chunked Open-Meteo hourly weather data across a station's date span."""
    chunks = chunk_date_range(span.start_date, span.end_date, config.weather.chunk_days)
    station_weather: dict[str, dict[str, float | None]] = {}
    observed_units: dict[str, str] = {}
    delay = config.weather.request_delay_seconds

    for chunk_start, chunk_end in chunks:
        if has_made_request and delay > 0:
            sleep_fn(delay)

        logger.debug(
            "Fetching Open-Meteo hourly weather for station %s (%s to %s)",
            span.station_id,
            chunk_start.isoformat(),
            chunk_end.isoformat(),
        )
        series = weather_client.fetch_hourly(
            span.latitude,
            span.longitude,
            chunk_start,
            chunk_end,
            config.weather.hourly_variables,
            timezone=config.weather.timezone,
            wind_speed_unit=config.weather.wind_speed_unit,
        )
        has_made_request = True
        observed_units.update(series.units)

        for hour_key, values in series.records_by_hour.items():
            if hour_key in station_weather:
                station_weather[hour_key].update(values)
            else:
                station_weather[hour_key] = dict(values)

    return station_weather, observed_units, has_made_request


def _append_station_rows(
    output_path: Path,
    fieldnames: Sequence[str],
    rows: Sequence[Mapping[str, str]],
    *,
    encoding: str,
) -> None:
    """Append one station's enriched rows to the Stage 5 output CSV."""
    with open(output_path, mode="a", encoding=encoding, newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writerows(rows)


def enrich_with_weather(
    config: PipelineConfig,
    checkpoint: CheckpointManager,
    weather_client: WeatherClientProtocol,
    *,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, str]:
    """Run Stage 5 Open-Meteo weather enrichment with station-level checkpoint resume.

    Reads ``config.paths.sensor_values_collapsed_file`` without mutating it,
    fetches ERA5 hourly meteorology per station in chunked UTC date spans, and
    writes ``config.paths.sensor_values_enriched_file`` station-by-station,
    overwriting with a fresh header when ``weather_station_idx == 0`` (or when
    the output file is missing/empty) and appending BOM-free rows on resume,
    updating ``checkpoint.state.weather_station_idx`` after each completed station.

    Args:
        config: Validated immutable pipeline configuration.
        checkpoint: Atomic checkpoint manager tracking ``weather_station_idx``.
        weather_client: Client implementing ``WeatherClientProtocol``.
        sleep_fn: Injectable sleep function for rate-limiting between API calls.

    Returns:
        Merged mapping of Open-Meteo ``hourly_units`` observed across fetched
        responses (for example, ``{"temperature_2m": "°C"}``), or ``{}`` when
        resuming past all stations (``weather_station_idx >= len(station_ids)``),
        when no stations exist, or when no station yields a valid query span.

    Raises:
        FileNotFoundError: If Stage 4 ``sensor_values_collapsed.csv`` does not exist.
        ValueError: If the collapsed CSV is malformed, lacks required columns,
            or collides with configured weather variable column names.
        OpenMeteoError: If Open-Meteo API requests or network calls fail
            (propagated without advancing ``weather_station_idx``).
        OSError: If reading/writing CSV files or persisting the checkpoint fails.
    """
    collapsed_path = config.paths.sensor_values_collapsed_file
    output_path = config.paths.sensor_values_enriched_file
    csv_encoding = config.transform.csv_encoding
    hourly_variables = config.weather.hourly_variables

    collapsed_fieldnames, collapsed_rows = _read_collapsed_csv(
        collapsed_path, encoding=csv_encoding
    )
    overlapping = [col for col in hourly_variables if col in collapsed_fieldnames]
    if overlapping:
        raise ValueError(
            "Collapsed CSV already contains configured weather variable column(s): "
            f"{', '.join(overlapping)}"
        )

    output_fieldnames = [*collapsed_fieldnames, *hourly_variables]
    grouped_stations = group_rows_by_station(collapsed_rows)
    station_ids = list(grouped_stations.keys())

    output_path.parent.mkdir(parents=True, exist_ok=True)
    start_idx = checkpoint.state.weather_station_idx
    write_header = (
        (not output_path.exists()) or output_path.stat().st_size == 0 or start_idx == 0
    )
    if write_header:
        with open(output_path, mode="w", encoding=csv_encoding, newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=output_fieldnames)
            writer.writeheader()

    if start_idx >= len(station_ids):
        logger.info(
            "Stage 5 already complete or no stations to enrich (start_idx=%d, total_stations=%d).",
            start_idx,
            len(station_ids),
        )
        return {}

    append_codec = _append_encoding(csv_encoding)
    observed_units: dict[str, str] = {}
    has_made_request = False

    logger.info(
        "Enriching %d station(s) starting at weather_station_idx=%d",
        len(station_ids),
        start_idx,
    )
    for idx in range(start_idx, len(station_ids)):
        station_id = station_ids[idx]
        station_rows = grouped_stations[station_id]
        span = compute_station_date_span(station_id, station_rows)

        if span is None:
            station_weather: dict[str, dict[str, float | None]] = {}
        else:
            station_weather, chunk_units, has_made_request = _fetch_station_weather(
                span,
                config,
                weather_client,
                sleep_fn=sleep_fn,
                has_made_request=has_made_request,
            )
            observed_units.update(chunk_units)

        enriched_rows = merge_weather_into_station_rows(
            station_rows, station_weather, hourly_variables
        )
        _append_station_rows(
            output_path,
            output_fieldnames,
            enriched_rows,
            encoding=append_codec,
        )
        checkpoint.update_weather_station(idx + 1)
        logger.info(
            "Enriched station %s (%d/%d, %d row(s))",
            station_id,
            idx + 1,
            len(station_ids),
            len(enriched_rows),
        )

    # log were the final file is written to
    logger.info("Stage 5 complete; enriched CSV written to %s", output_path.resolve())

    return observed_units
