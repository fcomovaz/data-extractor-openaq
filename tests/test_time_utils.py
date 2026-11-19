from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from air_data.time_utils import (
    compute_relative_start_iso,
    floor_to_hour,
    format_utc_iso,
    parse_utc_timestamp,
)


def test_parse_utc_timestamp_handles_iso_z_space_microseconds_and_open_meteo() -> None:
    assert parse_utc_timestamp("2024-05-01T14:35:22Z") == datetime(2024, 5, 1, 14, 35, 22)
    assert parse_utc_timestamp("2024-05-01T14:35:22") == datetime(2024, 5, 1, 14, 35, 22)
    assert parse_utc_timestamp("2024-05-01 14:35:22") == datetime(2024, 5, 1, 14, 35, 22)
    assert parse_utc_timestamp("2024-05-01T14:35:22.123456Z") == datetime(
        2024, 5, 1, 14, 35, 22, 123456
    )
    assert parse_utc_timestamp("2024-05-01 14:35:22.654321") == datetime(
        2024, 5, 1, 14, 35, 22, 654321
    )
    assert parse_utc_timestamp("2024-05-01T14:00") == datetime(2024, 5, 1, 14, 0, 0)
    assert parse_utc_timestamp("  2024-05-01T14:35:22Z  ") == datetime(
        2024, 5, 1, 14, 35, 22
    )

    parsed_z = parse_utc_timestamp("2024-05-01T14:35:22Z")
    assert parsed_z is not None
    assert parsed_z.tzinfo is None


def test_parse_utc_timestamp_converts_offsets_and_rejects_invalid() -> None:
    converted = parse_utc_timestamp("2024-05-01T08:30:00-06:00")
    assert converted == datetime(2024, 5, 1, 14, 30, 0)
    assert converted is not None
    assert converted.tzinfo is None

    assert parse_utc_timestamp("2024-05-01T16:30:00+02:00") == datetime(
        2024, 5, 1, 14, 30, 0
    )
    assert parse_utc_timestamp("") is None
    assert parse_utc_timestamp("   ") is None
    assert parse_utc_timestamp("not-a-timestamp") is None
    assert parse_utc_timestamp("2024-13-45T00:00:00") is None


def test_floor_to_hour_and_format_utc_iso() -> None:
    dt = datetime(2024, 5, 1, 14, 59, 59, 999999)
    floored = floor_to_hour(dt)
    assert floored == datetime(2024, 5, 1, 14, 0, 0, 0)
    assert format_utc_iso(floored) == "2024-05-01T14:00:00"
    assert format_utc_iso(dt) == "2024-05-01T14:59:59"

    offset_dt = datetime(2024, 5, 1, 8, 30, 15, tzinfo=timezone(timedelta(hours=-6)))
    assert format_utc_iso(offset_dt) == "2024-05-01T14:30:15"


def test_compute_relative_start_iso_uses_config_day_multipliers() -> None:
    now = datetime(2024, 6, 15, 12, 30, 45)

    assert (
        compute_relative_start_iso(
            now_utc=now,
            months=None,
            years=None,
            days_per_month=30,
            days_per_year=365,
        )
        is None
    )

    assert (
        compute_relative_start_iso(
            now_utc=now,
            months=2,
            years=None,
            days_per_month=28,
            days_per_year=365,
        )
        == "2024-04-20T12:30:45Z"
    )

    assert (
        compute_relative_start_iso(
            now_utc=now,
            months=None,
            years=1,
            days_per_month=30,
            days_per_year=360,
        )
        == "2023-06-21T12:30:45Z"
    )

    aware_now = datetime(2024, 6, 15, 6, 30, 45, tzinfo=timezone(timedelta(hours=-6)))
    assert (
        compute_relative_start_iso(
            now_utc=aware_now,
            months=1,
            years=None,
            days_per_month=15,
            days_per_year=365,
        )
        == "2024-05-31T12:30:45Z"
    )


def test_compute_relative_start_iso_validates_arguments() -> None:
    now = datetime(2024, 6, 15, 12, 0, 0)

    with pytest.raises(ValueError):
        compute_relative_start_iso(
            now_utc=now,
            months=1,
            years=1,
            days_per_month=30,
            days_per_year=365,
        )

    with pytest.raises(ValueError):
        compute_relative_start_iso(
            now_utc=now,
            months=0,
            years=None,
            days_per_month=30,
            days_per_year=365,
        )

    with pytest.raises(ValueError):
        compute_relative_start_iso(
            now_utc=now,
            months=None,
            years=-1,
            days_per_month=30,
            days_per_year=365,
        )

    with pytest.raises(ValueError):
        compute_relative_start_iso(
            now_utc=now,
            months=1,
            years=None,
            days_per_month=0,
            days_per_year=365,
        )

    with pytest.raises(ValueError):
        compute_relative_start_iso(
            now_utc=now,
            months=None,
            years=1,
            days_per_month=30,
            days_per_year=0,
        )
