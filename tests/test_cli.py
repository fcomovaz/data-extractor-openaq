"""Unit and integration tests for the air_data CLI and 5-stage orchestration."""

from __future__ import annotations

import csv
import json
from collections.abc import Sequence
from datetime import date
from pathlib import Path
from typing import Any

import pytest
from conftest import write_test_project

from air_data.models import WeatherSeries
from air_data.state import CheckpointManager


class _FakeOpenAQClient:
    """In-memory fake OpenAQ client implementing OpenAQClientProtocol."""

    calls: list[tuple[str, Any]] = []

    def __init__(self, api_key: str, host: str, timeout_seconds: float) -> None:
        self.api_key = api_key
        self.host = host
        self.timeout_seconds = timeout_seconds

    def __enter__(self) -> _FakeOpenAQClient:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        return None

    def get_location(self, location_id: str) -> dict[str, Any]:
        _FakeOpenAQClient.calls.append(("get_location", location_id))
        return {
            "id": int(location_id),
            "name": "Félix Osores",
            "locality": "Querétaro",
            "coordinates": {"longitude": -100.443, "latitude": 20.641},
            "datetimeFirst": {"utc": "2025-01-01T00:00:00Z"},
            "datetimeLast": {"utc": "2025-01-01T02:00:00Z"},
            "sensors": [
                {
                    "id": 1001,
                    "parameter": {"name": "co", "units": "ppm"},
                },
                {
                    "id": 1002,
                    "parameter": {"name": "o3", "units": "µg/m³"},
                },
            ],
        }

    def get_sensor_measurements(
        self,
        sensor_id: str,
        *,
        page: int,
        limit: int,
        datetime_from: str | None = None,
        datetime_to: str | None = None,
    ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        _FakeOpenAQClient.calls.append(
            ("get_sensor_measurements", sensor_id, page, datetime_from, datetime_to)
        )
        if page > 1:
            return {"found": 2}, []
        if str(sensor_id) == "1001":
            return (
                {"found": 2},
                [
                    {
                        "value": 0.4,
                        "period": {"datetimeFrom": {"utc": "2025-01-01T00:15:00Z"}},
                    },
                    {
                        "value": 0.6,
                        "period": {"datetimeFrom": {"utc": "2025-01-01T00:45:00Z"}},
                    },
                ],
            )
        return (
            {"found": 2},
            [
                {
                    "value": 42.0,
                    "period": {"datetimeFrom": {"utc": "2025-01-01T00:20:00Z"}},
                },
                {
                    "value": 50.0,
                    "period": {"datetimeFrom": {"utc": "2025-01-01T01:10:00Z"}},
                },
            ],
        )


class _FakeOpenMeteoClient:
    """In-memory fake Open-Meteo client implementing WeatherClientProtocol."""

    calls: list[tuple[float, float, date, date]] = []

    def __init__(
        self,
        host: str,
        api_path: str,
        timeout_seconds: float,
        max_retries: int,
        retry_backoff_seconds: float,
    ) -> None:
        self.host = host
        self.api_path = api_path
        self.timeout_seconds = timeout_seconds
        self.max_retries = max_retries
        self.retry_backoff_seconds = retry_backoff_seconds

    def __enter__(self) -> _FakeOpenMeteoClient:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        return None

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
        _FakeOpenMeteoClient.calls.append((latitude, longitude, start_date, end_date))
        units = {var: "unit" for var in hourly_variables}
        units["temperature_2m"] = "°C"
        units["wind_speed_10m"] = "m/s"

        hour_0: dict[str, float | None] = {var: 1.0 for var in hourly_variables}
        hour_0["temperature_2m"] = 18.5
        hour_1: dict[str, float | None] = {var: 2.0 for var in hourly_variables}
        hour_1["temperature_2m"] = None  # Simulates ERA5 reanalysis lag null

        return WeatherSeries(
            records_by_hour={
                "2025-01-01T00:00:00": hour_0,
                "2025-01-01T01:00:00": hour_1,
            },
            units=units,
        )


def test_build_parser_accepts_all_stages_and_rejects_conflicting_date_flags() -> None:
    """Verify CLI parser stage choices, defaults, and mutually exclusive date options."""
    from air_data.cli import build_parser

    parser = build_parser()
    for stage in (
        "all",
        "extract-list",
        "extract-values",
        "convert-wide",
        "collapse-wide",
        "enrich-weather",
    ):
        args = parser.parse_args(["--config", "configs/pipeline.toml", "--stage", stage])
        assert args.stage == stage
        assert args.log_level == "INFO"
        assert args.reset_checkpoint is False

    with pytest.raises(SystemExit):
        parser.parse_args(
            ["--config", "configs/pipeline.toml", "--months", "3", "--years", "1"]
        )

    with pytest.raises(SystemExit):
        parser.parse_args(
            [
                "--config",
                "configs/pipeline.toml",
                "--months",
                "3",
                "--datetime-from",
                "2025-01-01T00:00:00Z",
            ]
        )

    with pytest.raises(SystemExit):
        parser.parse_args(["--config", "configs/pipeline.toml", "--stage", "invalid"])


def test_main_fails_fast_when_key_or_stations_missing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify preflight exits cleanly before creating outputs or calling any API."""
    from air_data import cli

    project_root, config_path = write_test_project(tmp_path)
    monkeypatch.delenv("OPENAQ_API_KEY", raising=False)

    def _forbidden_client(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("HTTP client should not be instantiated on preflight failure")

    monkeypatch.setattr(cli, "OpenAQClient", _forbidden_client)
    monkeypatch.setattr(cli, "OpenMeteoClient", _forbidden_client)

    (project_root / "configs" / "openaq-key.txt").unlink()
    with pytest.raises(SystemExit, match=r"^error:"):
        cli.main(["--config", str(config_path)])
    assert not (project_root / "results").exists()

    (project_root / "configs" / "openaq-key.txt").write_text(
        "valid-key\n", encoding="utf-8"
    )
    (project_root / "configs" / "stations.txt").unlink()
    with pytest.raises(SystemExit, match=r"^error:"):
        cli.main(["--config", str(config_path)])
    assert not (project_root / "results").exists()


def test_main_executes_full_5_stage_pipeline_with_fake_clients_and_writes_snapshot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify end-to-end 5-stage orchestration, unit-tagged columns, and secret-free snapshot."""
    from air_data import cli

    project_root, config_path = write_test_project(
        tmp_path,
        overrides={
            "openaq": {"request_delay_seconds": 0.0},
            "weather": {"request_delay_seconds": 0.0},
        },
    )
    secret_token = "TOP_SECRET_OPENAQ_TOKEN_999"
    (project_root / "configs" / "openaq-key.txt").write_text(
        f"{secret_token}\n", encoding="utf-8"
    )
    (project_root / "configs" / "stations.txt").write_text(
        "235220\n", encoding="utf-8"
    )

    _FakeOpenAQClient.calls = []
    _FakeOpenMeteoClient.calls = []
    monkeypatch.setattr(cli, "OpenAQClient", _FakeOpenAQClient)
    monkeypatch.setattr(cli, "OpenMeteoClient", _FakeOpenMeteoClient)

    exit_code = cli.main(["--config", str(config_path), "--months", "1"])
    assert exit_code == 0

    results_dir = project_root / "results"
    for filename in (
        "sensor_list.csv",
        "sensor_values.csv",
        "sensor_values_wide.csv",
        "sensor_values_collapsed.csv",
        "sensor_values_enriched.csv",
        "etl_checkpoint.json",
        "etl_requests.log",
        "resolved_config.json",
    ):
        assert (results_dir / filename).is_file()

    with open(
        results_dir / "sensor_values_enriched.csv",
        "r",
        newline="",
        encoding="utf-8-sig",
    ) as handle:
        rows = list(csv.DictReader(handle))

    assert len(rows) == 2
    assert rows[0]["station_name"] == "Félix Osores"
    assert rows[0]["sensor_timestamp"] == "2025-01-01T00:00:00"
    assert rows[0]["co_ppm"] == "0.5"
    assert rows[0]["o3_ug_m3"] == "42.0"
    assert rows[0]["temperature_2m"] == "18.5"
    assert rows[1]["sensor_timestamp"] == "2025-01-01T01:00:00"
    assert rows[1]["o3_ug_m3"] == "50.0"
    assert rows[1]["temperature_2m"] == ""

    snapshot_text = (results_dir / "resolved_config.json").read_text(encoding="utf-8")
    assert secret_token not in snapshot_text
    snapshot = json.loads(snapshot_text)
    assert snapshot["stage"] == "all"
    assert snapshot["datetime_from"] is not None
    assert snapshot["weather_units"]["temperature_2m"] == "°C"
    assert snapshot["weather_units"]["wind_speed_10m"] == "m/s"


def test_main_works_from_different_cwd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify CLI anchors outputs to project_root even when run from another directory."""
    from air_data import cli

    project_root, config_path = write_test_project(
        tmp_path / "proj",
        overrides={"openaq": {"request_delay_seconds": 0.0}},
    )
    (project_root / "configs" / "stations.txt").write_text("235220\n", encoding="utf-8")
    other_cwd = tmp_path / "other_cwd"
    other_cwd.mkdir()

    _FakeOpenAQClient.calls = []
    monkeypatch.setattr(cli, "OpenAQClient", _FakeOpenAQClient)
    monkeypatch.chdir(other_cwd)

    exit_code = cli.main(["--config", str(config_path), "--stage", "extract-list"])
    assert exit_code == 0
    assert (project_root / "results" / "sensor_list.csv").is_file()
    assert not (other_cwd / "results").exists()


def test_main_enrich_weather_stage_runs_independently(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify --stage enrich-weather runs standalone without touching Stage 4 CSV."""
    from air_data import cli

    project_root, config_path = write_test_project(
        tmp_path,
        overrides={"weather": {"request_delay_seconds": 0.0}},
    )
    results_dir = project_root / "results"
    results_dir.mkdir(parents=True, exist_ok=True)
    collapsed_path = results_dir / "sensor_values_collapsed.csv"

    with open(collapsed_path, "w", newline="", encoding="utf-8-sig") as handle:
        writer = csv.DictWriter(
            handle,
            fieldnames=[
                "station_id",
                "station_name",
                "station_longitude",
                "station_latitude",
                "sensor_timestamp",
                "pm25_ug_m3",
            ],
        )
        writer.writeheader()
        writer.writerow(
            {
                "station_id": "235234",
                "station_name": "Epigmenio González",
                "station_longitude": "-100.409",
                "station_latitude": "20.625",
                "sensor_timestamp": "2025-01-01T00:00:00",
                "pm25_ug_m3": "14.25",
            }
        )
    collapsed_bytes_before = collapsed_path.read_bytes()

    def _forbidden_openaq(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("OpenAQClient must not run during enrich-weather stage")

    _FakeOpenMeteoClient.calls = []
    monkeypatch.setattr(cli, "OpenAQClient", _forbidden_openaq)
    monkeypatch.setattr(cli, "OpenMeteoClient", _FakeOpenMeteoClient)

    exit_code = cli.main(["--config", str(config_path), "--stage", "enrich-weather"])
    assert exit_code == 0
    assert collapsed_path.read_bytes() == collapsed_bytes_before

    with open(
        results_dir / "sensor_values_enriched.csv",
        "r",
        newline="",
        encoding="utf-8-sig",
    ) as handle:
        enriched_rows = list(csv.DictReader(handle))

    assert len(enriched_rows) == 1
    assert enriched_rows[0]["station_name"] == "Epigmenio González"
    assert enriched_rows[0]["pm25_ug_m3"] == "14.25"
    assert enriched_rows[0]["temperature_2m"] == "18.5"

    snapshot = json.loads(
        (results_dir / "resolved_config.json").read_text(encoding="utf-8")
    )
    assert snapshot["stage"] == "enrich-weather"
    assert snapshot["weather_units"]["temperature_2m"] == "°C"


def test_main_handles_keyboard_interrupt_saves_checkpoint_and_returns_130(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify KeyboardInterrupt persists checkpoint and returns exit code 130."""
    from air_data import cli

    project_root, config_path = write_test_project(
        tmp_path,
        overrides={"openaq": {"request_delay_seconds": 0.0}},
    )
    (project_root / "configs" / "stations.txt").write_text(
        "235220\n235234\n", encoding="utf-8"
    )

    class _InterruptingOpenAQClient(_FakeOpenAQClient):
        def get_location(self, location_id: str) -> dict[str, Any]:
            if location_id == "235234":
                raise KeyboardInterrupt
            return super().get_location(location_id)

    monkeypatch.setattr(cli, "OpenAQClient", _InterruptingOpenAQClient)

    exit_code = cli.main(["--config", str(config_path), "--stage", "extract-list"])
    assert exit_code == 130

    ckpt = CheckpointManager(project_root / "results" / "etl_checkpoint.json")
    assert ckpt.state.station_idx == 1


def test_main_reset_checkpoint_clears_prior_indices(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify --reset-checkpoint resets checkpoint state prior to stage execution."""
    from air_data import cli

    project_root, config_path = write_test_project(
        tmp_path,
        overrides={"openaq": {"request_delay_seconds": 0.0}},
    )
    (project_root / "configs" / "stations.txt").write_text("235220\n", encoding="utf-8")
    ckpt = CheckpointManager(project_root / "results" / "etl_checkpoint.json")
    ckpt.update_station(99)

    _FakeOpenAQClient.calls = []
    monkeypatch.setattr(cli, "OpenAQClient", _FakeOpenAQClient)

    exit_code = cli.main(
        [
            "--config",
            str(config_path),
            "--stage",
            "extract-list",
            "--reset-checkpoint",
        ]
    )
    assert exit_code == 0
    assert [c[1] for c in _FakeOpenAQClient.calls if c[0] == "get_location"] == ["235220"]


def test_run_pipeline_uses_injected_factories_and_rejects_unknown_stage(
    tmp_path: Path,
) -> None:
    """Verify run_pipeline accepts custom client factories and validates stage names."""
    from air_data.cli import run_pipeline
    from air_data.config import load_config, validate_startup_inputs

    project_root, config_path = write_test_project(
        tmp_path,
        overrides={"openaq": {"request_delay_seconds": 0.0}},
    )
    (project_root / "configs" / "stations.txt").write_text("235220\n", encoding="utf-8")
    cfg = load_config(config_path)
    startup = validate_startup_inputs(cfg, environ={})

    _FakeOpenAQClient.calls = []
    snapshot_path = run_pipeline(
        cfg,
        startup,
        stage="extract-list",
        datetime_from=None,
        datetime_to=None,
        reset_checkpoint=False,
        openaq_client_factory=lambda c, s: _FakeOpenAQClient(
            s.api_key, c.openaq.api_host, c.openaq.timeout_seconds
        ),
    )
    assert snapshot_path == cfg.paths.config_snapshot_file
    assert snapshot_path.is_file()
    assert [c[1] for c in _FakeOpenAQClient.calls if c[0] == "get_location"] == ["235220"]

    with pytest.raises(ValueError, match="Unsupported stage"):
        run_pipeline(
            cfg,
            startup,
            stage="unknown-stage",
            datetime_from=None,
            datetime_to=None,
            reset_checkpoint=False,
        )


def test_main_validates_date_bounds_and_supports_env_api_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify invalid date flags fail fast before outputs and env API key works without file."""
    from air_data import cli

    project_root, config_path = write_test_project(
        tmp_path,
        overrides={"openaq": {"request_delay_seconds": 0.0}},
    )
    (project_root / "configs" / "openaq-key.txt").unlink()
    (project_root / "configs" / "stations.txt").write_text("235220\n", encoding="utf-8")
    monkeypatch.setenv("OPENAQ_API_KEY", "env-cli-key")
    monkeypatch.setattr(cli, "OpenAQClient", _FakeOpenAQClient)

    with pytest.raises(SystemExit, match=r"^error:"):
        cli.main(["--config", str(config_path), "--datetime-from", "not-a-date"])
    assert not (project_root / "results").exists()

    with pytest.raises(SystemExit, match=r"^error:"):
        cli.main(
            [
                "--config",
                str(config_path),
                "--datetime-from",
                "2025-02-01T00:00:00Z",
                "--datetime-to",
                "2025-01-01T00:00:00Z",
            ]
        )
    assert not (project_root / "results").exists()

    _FakeOpenAQClient.calls = []
    exit_code = cli.main(["--config", str(config_path), "--stage", "extract-list"])
    assert exit_code == 0
    assert (project_root / "results" / "sensor_list.csv").is_file()

