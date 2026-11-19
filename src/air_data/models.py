"""Immutable domain data containers and client protocols for air-data.

Defines pure data structures and structural typing protocols shared across
configuration, extraction, transformation, and Open-Meteo weather enrichment
stages without introducing third-party runtime dependencies.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from typing import Any, Protocol


@dataclass(frozen=True, slots=True)
class StartupInputs:
    """Validated runtime credentials and target stations loaded at startup.

    Attributes:
        api_key: Non-empty OpenAQ API key resolved from environment or file.
        station_ids: Ordered non-empty tuple of OpenAQ station identifiers.
    """

    api_key: str
    station_ids: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class WeatherSeries:
    """Hourly meteorological observations returned by an Open-Meteo client.

    Attributes:
        records_by_hour: Mapping from UTC ISO hour string
            (``YYYY-MM-DDTHH:00:00``) to a mapping of hourly variable names to
            float values (or ``None`` when ERA5 reanalysis data is lagged/missing).
        units: Mapping from Open-Meteo hourly variable name to reported unit
            strings (for example, ``"°C"``, ``"%"``, or ``"m/s"``).
    """

    records_by_hour: dict[str, dict[str, float | None]]
    units: dict[str, str]


@dataclass(frozen=True, slots=True)
class StationDateSpan:
    """Validated geographic coordinates and inclusive UTC date span for a station.

    Attributes:
        station_id: OpenAQ station identifier.
        latitude: Station latitude in WGS84 decimal degrees within ``[-90, 90]``.
        longitude: Station longitude in WGS84 decimal degrees within ``[-180, 180]``.
        start_date: Inclusive earliest UTC observation date.
        end_date: Inclusive latest UTC observation date.
    """

    station_id: str
    latitude: float
    longitude: float
    start_date: date
    end_date: date


class OpenAQClientProtocol(Protocol):
    """Structural protocol for OpenAQ v3 API client implementations."""

    def get_location(self, location_id: str) -> dict[str, Any]:
        """Fetch location metadata and attached sensors for an OpenAQ station.

        Args:
            location_id: Numeric or string OpenAQ location identifier.

        Returns:
            Decoded location metadata dictionary unwrapped from ``results[0]``
            of the OpenAQ JSON payload.
        """
        ...

    def get_sensor_measurements(
        self,
        sensor_id: str,
        *,
        page: int,
        limit: int,
        datetime_from: str | None = None,
        datetime_to: str | None = None,
    ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        """Fetch one page of measurements for a single sensor.

        Args:
            sensor_id: OpenAQ sensor identifier.
            page: 1-based page index (must be ``>= 1``).
            limit: Maximum records requested per page (must be ``>= 1``).
            datetime_from: Optional inclusive UTC ISO-8601 start timestamp
                filter (for example, ``YYYY-MM-DDTHH:MM:SSZ``).
            datetime_to: Optional inclusive UTC ISO-8601 end timestamp filter
                (for example, ``YYYY-MM-DDTHH:MM:SSZ``).

        Returns:
            Tuple of ``(meta, results)`` extracted from the OpenAQ JSON payload.
        """
        ...


class WeatherClientProtocol(Protocol):
    """Structural protocol for Open-Meteo archive API client implementations."""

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
        """Fetch hourly meteorological variables for coordinates and date span.

        Args:
            latitude: WGS84 latitude in decimal degrees within ``[-90, 90]``.
            longitude: WGS84 longitude in decimal degrees within ``[-180, 180]``.
            start_date: Inclusive UTC start date.
            end_date: Inclusive UTC end date.
            hourly_variables: Ordered Open-Meteo hourly variable names.
            timezone: Open-Meteo timezone parameter (e.g., ``"GMT"`` or
                ``"UTC"``); must resolve to UTC/GMT so returned timestamps align
                as UTC.
            wind_speed_unit: Open-Meteo wind speed unit code.

        Returns:
            ``WeatherSeries`` keyed by ``YYYY-MM-DDTHH:00:00`` UTC timestamps.
        """
        ...
