"""Stage 3 and Stage 4 unit-safe CSV transformers.

Pivots long-format Stage 2 measurements into wide unit-tagged pollutant columns
(Stage 3) and aggregates measurements into independent hourly UTC averages per
station and unit-tagged pollutant column (Stage 4). Pure transformation helpers
have zero filesystem access and never average measurements across distinct units.

CSV Schemas:
    - Stage 3 (``sensor_values_wide.csv``): ``station_id``, ``station_name``,
      ``station_longitude``, ``station_latitude``, ``sensor_id``,
      ``<auto-discovered unit-tagged pollutant columns>``, ``sensor_timestamp``.
    - Stage 4 (``sensor_values_collapsed.csv``): ``station_id``,
      ``station_name``, ``station_longitude``, ``station_latitude``,
      ``sensor_timestamp`` (floored UTC hour ``YYYY-MM-DDTHH:00:00``),
      ``<auto-discovered unit-tagged pollutant columns>``.
"""

from __future__ import annotations

import csv
import logging
import math
import re
from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path

from air_data.config import PipelineConfig
from air_data.time_utils import floor_to_hour, format_utc_iso, parse_utc_timestamp

logger = logging.getLogger(__name__)

_UNIT_CHAR_REPLACEMENTS = str.maketrans(
    {
        "\u00b5": "u",  # MICRO SIGN (µ)
        "\u03bc": "u",  # GREEK SMALL LETTER MU (μ)
        "\u00b2": "2",  # SUPERSCRIPT TWO (²)
        "\u00b3": "3",  # SUPERSCRIPT THREE (³)
        "%": "pct",
    }
)
_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")

_WIDE_HEAD_COLUMNS: tuple[str, ...] = (
    "station_id",
    "station_name",
    "station_longitude",
    "station_latitude",
    "sensor_id",
)
_WIDE_TAIL_COLUMN = "sensor_timestamp"
_WIDE_METADATA_COLUMNS: frozenset[str] = frozenset(
    (*_WIDE_HEAD_COLUMNS, _WIDE_TAIL_COLUMN)
)
_COLLAPSED_HEAD_COLUMNS: tuple[str, ...] = (
    "station_id",
    "station_name",
    "station_longitude",
    "station_latitude",
    "sensor_timestamp",
)


def _slugify_pollutant(pollutant: str) -> str:
    """Normalize a pollutant name to an ASCII lowercase identifier."""
    cleaned = _NON_ALNUM_RE.sub("_", pollutant.strip().lower()).strip("_")
    return cleaned or "unknown"


def _slugify_unit(unit: str) -> str:
    """Normalize a physical unit string into a deterministic ASCII column suffix."""
    translated = unit.strip().translate(_UNIT_CHAR_REPLACEMENTS).lower()
    cleaned = _NON_ALNUM_RE.sub("_", translated).strip("_")
    return cleaned or "unknown"


def make_pollutant_column(pollutant: str, unit: str) -> str:
    """Build a deterministic ASCII unit-tagged pollutant column name.

    Normalizes both ``µ`` (U+00B5) and ``μ`` (U+03BC) to ``u``, ``²`` to ``2``,
    ``³`` to ``3``, and ``%`` to ``pct``; lowercases; replaces runs of
    non-``[a-z0-9]`` characters with ``_``; and falls back to ``"unknown"``
    when either the normalized ``pollutant`` or normalized ``unit`` is empty.

    Args:
        pollutant: Raw pollutant name (e.g., ``"o3"`` or ``"PM 2.5"``).
        unit: Raw physical unit string (e.g., ``"µg/m³"``, ``"ppm"``, ``"%"``).

    Returns:
        Unit-tagged ASCII column identifier formatted as
        ``"{pollutant_slug}_{unit_slug}"`` (e.g., ``"o3_ug_m3"``,
        ``"co_unknown"``, ``"unknown_ppm"``).
    """
    return f"{_slugify_pollutant(pollutant)}_{_slugify_unit(unit)}"


def _format_rounded_mean(values: Sequence[float], round_decimals: int) -> str:
    """Compute arithmetic mean rounded to ``round_decimals`` as a CSV string."""
    mean_val = sum(values) / len(values)
    rounded = round(mean_val, round_decimals) + 0.0
    if round_decimals == 0:
        return str(int(rounded))
    return str(rounded)


def pivot_sensor_rows_to_wide(
    rows: Iterable[Mapping[str, str]],
    *,
    allowed_pollutants: Sequence[str],
) -> tuple[list[str], list[dict[str, str]]]:
    """Pivot long-format Stage 2 rows into wide unit-tagged pollutant rows.

    Each output row corresponds to a unique
    ``(station_id, station_name, station_longitude, station_latitude, sensor_id, sensor_timestamp)``
    tuple. Rows with missing or blank ``sensor_pollutant`` are skipped, and
    duplicate ``(key, column)`` measurements follow last-write-wins semantics.
    When ``allowed_pollutants`` is empty, all discovered ``(pollutant, unit)``
    combinations are auto-discovered and ordered alphabetically by full column
    name; otherwise rows are filtered by lowercased base pollutant name and
    columns are ordered by base pollutant position in ``allowed_pollutants``
    then alphabetically by full column name.

    Args:
        rows: Iterable of long-format Stage 2 row mappings.
        allowed_pollutants: Ordered lowercased base pollutant filter; empty
            sequence includes every discovered pollutant and unit.

    Returns:
        Tuple ``(fieldnames, wide_rows)`` following the Stage 3 schema with no
        ``sensor_unit`` column and empty strings for unpopulated pollutant cells.
    """
    allowed_rank: dict[str, int] = {}
    for raw_name in allowed_pollutants:
        normalized = raw_name.strip().lower()
        if normalized and normalized not in allowed_rank:
            allowed_rank[normalized] = len(allowed_rank)

    discovered_columns: dict[str, str] = {}
    wide_records: dict[tuple[str, str, str, str, str, str], dict[str, str]] = {}

    for row in rows:
        base_pollutant = (row.get("sensor_pollutant") or "").strip().lower()
        if not base_pollutant:
            continue
        if allowed_rank and base_pollutant not in allowed_rank:
            continue

        unit_raw = row.get("sensor_unit") or ""
        col_name = make_pollutant_column(base_pollutant, unit_raw)
        discovered_columns.setdefault(col_name, base_pollutant)

        station_id = row.get("station_id") or ""
        station_name = row.get("station_name") or ""
        station_lon = row.get("station_longitude") or ""
        station_lat = row.get("station_latitude") or ""
        sensor_id = row.get("sensor_id") or ""
        sensor_ts = row.get("sensor_timestamp") or ""

        key = (
            station_id,
            station_name,
            station_lon,
            station_lat,
            sensor_id,
            sensor_ts,
        )
        record = wide_records.get(key)
        if record is None:
            record = {
                "station_id": station_id,
                "station_name": station_name,
                "station_longitude": station_lon,
                "station_latitude": station_lat,
                "sensor_id": sensor_id,
                "sensor_timestamp": sensor_ts,
            }
            wide_records[key] = record

        raw_val = row.get("sensor_value")
        record[col_name] = "" if raw_val is None else str(raw_val)

    if allowed_rank:
        ordered_pollutant_cols = sorted(
            discovered_columns.keys(),
            key=lambda col: (allowed_rank[discovered_columns[col]], col),
        )
    else:
        ordered_pollutant_cols = sorted(discovered_columns.keys())

    fieldnames = [
        *_WIDE_HEAD_COLUMNS,
        *ordered_pollutant_cols,
        _WIDE_TAIL_COLUMN,
    ]

    wide_rows: list[dict[str, str]] = []
    for record in wide_records.values():
        normalized_row = {col: record.get(col, "") for col in fieldnames}
        wide_rows.append(normalized_row)

    return fieldnames, wide_rows


def collapse_wide_rows_hourly(
    rows: Iterable[Mapping[str, str]],
    pollutant_columns: Sequence[str],
    *,
    round_decimals: int,
) -> list[dict[str, str]]:
    """Collapse wide rows to hourly UTC arithmetic averages per station.

    Floors each row's ``sensor_timestamp`` to the start of its UTC hour
    (``YYYY-MM-DDTHH:00:00``), groups by
    ``(station_id, station_name, station_longitude, station_latitude, hourly_ts)``,
    and averages every unit-tagged column in ``pollutant_columns``
    independently—never mixing distinct units. Rows with unparseable timestamps
    are skipped; empty, non-numeric, and non-finite (``nan``, ``inf``,
    ``-inf``) values are ignored. When ``round_decimals == 0``, rounded means
    are formatted as integer strings (e.g., ``"12"`` instead of ``"12.0"``).

    Args:
        rows: Iterable of Stage 3 wide row mappings.
        pollutant_columns: Ordered unit-tagged pollutant column names to aggregate.
        round_decimals: Number of decimal places for rounding hourly means (``>= 0``).

    Returns:
        List of Stage 4 row dictionaries sorted deterministically by
        ``(station_id, sensor_timestamp, station_name, station_longitude, station_latitude)``
        (primary ``(station_id, sensor_timestamp)`` with station metadata
        tie-breakers).

    Raises:
        ValueError: If ``round_decimals < 0``.
    """
    if round_decimals < 0:
        raise ValueError(f"round_decimals must be >= 0, got {round_decimals}.")

    grouped: dict[
        tuple[str, str, str, str, str], dict[str, list[float]]
    ] = {}
    col_list = list(pollutant_columns)

    for row in rows:
        ts_raw = row.get("sensor_timestamp") or ""
        parsed_dt = parse_utc_timestamp(ts_raw)
        if parsed_dt is None:
            continue

        hourly_ts = format_utc_iso(floor_to_hour(parsed_dt))
        key = (
            row.get("station_id") or "",
            row.get("station_name") or "",
            row.get("station_longitude") or "",
            row.get("station_latitude") or "",
            hourly_ts,
        )

        bucket = grouped.get(key)
        if bucket is None:
            bucket = defaultdict(list)
            grouped[key] = bucket

        for col in col_list:
            raw_val = row.get(col)
            if raw_val is None:
                continue
            stripped = str(raw_val).strip()
            if not stripped:
                continue
            try:
                numeric = float(stripped)
            except ValueError:
                continue
            if math.isfinite(numeric):
                bucket[col].append(numeric)

    sorted_items = sorted(
        grouped.items(),
        key=lambda item: (item[0][0], item[0][4], item[0][1], item[0][2], item[0][3]),
    )

    collapsed_rows: list[dict[str, str]] = []
    for (station_id, station_name, station_lon, station_lat, hourly_ts), bucket in sorted_items:
        out_row: dict[str, str] = {
            "station_id": station_id,
            "station_name": station_name,
            "station_longitude": station_lon,
            "station_latitude": station_lat,
            "sensor_timestamp": hourly_ts,
        }
        for col in col_list:
            vals = bucket.get(col)
            out_row[col] = (
                _format_rounded_mean(vals, round_decimals) if vals else ""
            )
        collapsed_rows.append(out_row)

    return collapsed_rows


def convert_sensor_values_to_wide(config: PipelineConfig) -> Path:
    """Stage 3: Pivot ``sensor_values.csv`` into unit-tagged wide format.

    Args:
        config: Resolved ``PipelineConfig`` providing CSV paths, encoding, and
            allowed base pollutant filter.

    Returns:
        Path to the written ``sensor_values_wide.csv`` file.

    Raises:
        FileNotFoundError: If ``config.paths.sensor_values_file`` does not exist.
    """
    input_path = config.paths.sensor_values_file
    output_path = config.paths.sensor_values_wide_file
    if not input_path.is_file():
        raise FileNotFoundError(
            f"Input file {input_path} does not exist. Run Stage 2 (extract-values) first."
        )

    encoding = config.transform.csv_encoding
    with open(input_path, "r", newline="", encoding=encoding) as handle:
        reader = csv.DictReader(handle)
        fieldnames, wide_rows = pivot_sensor_rows_to_wide(
            reader, allowed_pollutants=config.transform.pollutants
        )

    output_path.parent.mkdir(parents=True, exist_ok=True)
    with open(output_path, "w", newline="", encoding=encoding) as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(wide_rows)

    logger.info(
        "Stage 3 complete: wrote %d wide row(s) with %d column(s) to %s",
        len(wide_rows),
        len(fieldnames),
        output_path,
    )
    return output_path


def collapse_sensor_values_wide(config: PipelineConfig) -> Path:
    """Stage 4: Aggregate ``sensor_values_wide.csv`` into hourly UTC averages.

    Assumes every column in ``sensor_values_wide.csv`` other than the six
    Stage 3 metadata columns (``station_id``, ``station_name``,
    ``station_longitude``, ``station_latitude``, ``sensor_id``,
    ``sensor_timestamp``) is a numeric unit-tagged pollutant column to aggregate.

    Args:
        config: Resolved ``PipelineConfig`` providing CSV paths, encoding, and
            ``transform.round_decimals``.

    Returns:
        Path to the written ``sensor_values_collapsed.csv`` file.

    Raises:
        FileNotFoundError: If ``config.paths.sensor_values_wide_file`` does not exist.
        ValueError: If ``config.transform.round_decimals < 0``.
        OSError: If reading or writing the CSV files fails.
    """
    input_path = config.paths.sensor_values_wide_file
    output_path = config.paths.sensor_values_collapsed_file
    if not input_path.is_file():
        raise FileNotFoundError(
            f"Input file {input_path} does not exist. Run Stage 3 (convert-wide) first."
        )

    encoding = config.transform.csv_encoding
    with open(input_path, "r", newline="", encoding=encoding) as handle:
        reader = csv.DictReader(handle)
        in_fields = list(reader.fieldnames or ())
        pollutant_columns = [
            col for col in in_fields if col not in _WIDE_METADATA_COLUMNS
        ]
        collapsed_rows = collapse_wide_rows_hourly(
            reader,
            pollutant_columns,
            round_decimals=config.transform.round_decimals,
        )

    out_fields = [*_COLLAPSED_HEAD_COLUMNS, *pollutant_columns]
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with open(output_path, "w", newline="", encoding=encoding) as handle:
        writer = csv.DictWriter(handle, fieldnames=out_fields)
        writer.writeheader()
        writer.writerows(collapsed_rows)

    logger.info(
        "Stage 4 complete: wrote %d hourly collapsed row(s) to %s",
        len(collapsed_rows),
        output_path,
    )
    return output_path
