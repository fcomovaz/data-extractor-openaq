from __future__ import annotations

import json
import logging
from dataclasses import FrozenInstanceError
from pathlib import Path

import pytest

from air_data.state import CheckpointManager, ETLState


def test_etl_state_is_frozen_slotted_with_defaults() -> None:
    state = ETLState()
    assert state == ETLState(
        station_idx=0,
        sensor_idx=0,
        page_idx=1,
        weather_station_idx=0,
    )
    assert hasattr(ETLState, "__slots__")
    assert not hasattr(state, "__dict__")

    with pytest.raises(FrozenInstanceError):
        state.station_idx = 2  # type: ignore[misc]


def test_checkpoint_roundtrip_and_atomic_save(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    checkpoint_path = tmp_path / "nested" / "etl_checkpoint.json"
    replace_calls: list[tuple[Path, Path]] = []
    original_replace = Path.replace

    def tracking_replace(self: Path, target: Path) -> Path:
        replace_calls.append((self, target))
        return original_replace(self, target)

    monkeypatch.setattr(Path, "replace", tracking_replace)

    manager = CheckpointManager(checkpoint_path)
    assert manager.state == ETLState()
    assert not checkpoint_path.exists()

    manager.update_station(2)
    manager.update_sensor(5, page_idx=12)
    manager.update_page(13)
    manager.update_weather_station(4)

    assert len(replace_calls) == 4
    for src_tmp, dst_target in replace_calls:
        assert dst_target == checkpoint_path
        assert src_tmp.parent == checkpoint_path.parent
        assert src_tmp.name != checkpoint_path.name

    assert [p.name for p in checkpoint_path.parent.iterdir()] == ["etl_checkpoint.json"]

    persisted = json.loads(checkpoint_path.read_text(encoding="utf-8"))
    assert persisted == {
        "station_idx": 2,
        "sensor_idx": 5,
        "page_idx": 13,
        "weather_station_idx": 4,
    }

    reloaded = CheckpointManager(checkpoint_path)
    assert reloaded.state == ETLState(
        station_idx=2,
        sensor_idx=5,
        page_idx=13,
        weather_station_idx=4,
    )


def test_checkpoint_atomic_save_preserves_existing_file_on_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    checkpoint_path = tmp_path / "etl_checkpoint.json"
    manager = CheckpointManager(checkpoint_path)
    manager.update_station(3)
    original_text = checkpoint_path.read_text(encoding="utf-8")

    def failing_replace(self: Path, target: Path) -> Path:
        raise OSError("simulated atomic replace failure")

    monkeypatch.setattr(Path, "replace", failing_replace)
    with pytest.raises(OSError, match="simulated atomic replace failure"):
        manager.update_station(99)

    assert checkpoint_path.read_text(encoding="utf-8") == original_text
    assert [p.name for p in tmp_path.iterdir()] == ["etl_checkpoint.json"]


def test_checkpoint_loads_older_json_without_weather_station_idx(tmp_path: Path) -> None:
    checkpoint_path = tmp_path / "etl_checkpoint.json"
    checkpoint_path.write_text(
        json.dumps({"station_idx": 3, "sensor_idx": 0, "page_idx": 1}),
        encoding="utf-8",
    )

    manager = CheckpointManager(checkpoint_path)
    assert manager.state == ETLState(
        station_idx=3,
        sensor_idx=0,
        page_idx=1,
        weather_station_idx=0,
    )


def test_checkpoint_ignores_legacy_txt_fallback(tmp_path: Path) -> None:
    (tmp_path / "current-station-idx.txt").write_text("9", encoding="utf-8")
    (tmp_path / "current-sensor-idx.txt").write_text("8", encoding="utf-8")
    (tmp_path / "current-page-idx.txt").write_text("7", encoding="utf-8")
    vars_dir = tmp_path / ".vars"
    vars_dir.mkdir()
    (vars_dir / "current-station-idx.txt").write_text("5", encoding="utf-8")

    manager = CheckpointManager(tmp_path / "etl_checkpoint.json")
    assert manager.state == ETLState()


@pytest.mark.parametrize(
    "payload",
    [
        "{not valid json",
        "[1, 2, 3]",
        '{"station_idx": "bad"}',
        '{"station_idx": null}',
        '{"station_idx": true}',
        '{"station_idx": -1}',
        '{"page_idx": 0}',
        '{"weather_station_idx": -2}',
    ],
)
def test_checkpoint_falls_back_gracefully_on_corrupt_json(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, payload: str
) -> None:
    checkpoint_path = tmp_path / "etl_checkpoint.json"
    checkpoint_path.write_text(payload, encoding="utf-8")

    with caplog.at_level(logging.WARNING, logger="air_data.state"):
        manager = CheckpointManager(checkpoint_path)

    assert manager.state == ETLState()
    assert any(record.levelno == logging.WARNING for record in caplog.records)


def test_checkpoint_reset_all_restores_defaults(tmp_path: Path) -> None:
    checkpoint_path = tmp_path / "etl_checkpoint.json"
    manager = CheckpointManager(checkpoint_path)
    manager.update_station(4)
    manager.update_sensor(10, page_idx=7)
    manager.update_weather_station(2)

    manager.reset_all()
    assert manager.state == ETLState(
        station_idx=0,
        sensor_idx=0,
        page_idx=1,
        weather_station_idx=0,
    )

    reloaded = CheckpointManager(checkpoint_path)
    assert reloaded.state == ETLState(
        station_idx=0,
        sensor_idx=0,
        page_idx=1,
        weather_station_idx=0,
    )
