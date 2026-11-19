"""Immutable ETL checkpoint state and atomic JSON persistence.

Tracks resumable pipeline indices across Stage 1 (stations), Stage 2
(sensors and pages), and Stage 5 (weather enrichment stations). Checkpoints are
persisted exclusively in JSON using sibling temporary files and
``Path.replace`` so interrupted writes never corrupt the saved state.
"""

from __future__ import annotations

import json
import logging
import os
import tempfile
from dataclasses import asdict, dataclass, replace
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)


def _validate_int_bound(name: str, value: Any, *, min_value: int) -> int:
    """Validate that a checkpoint index is an integer meeting its lower bound."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(
            f"Checkpoint field '{name}' must be an int, got {type(value).__name__}."
        )
    if value < min_value:
        raise ValueError(
            f"Checkpoint field '{name}' must be >= {min_value}, got {value}."
        )
    return value


@dataclass(frozen=True, slots=True)
class ETLState:
    """Immutable checkpoint indices for resumable ETL execution.

    Attributes:
        station_idx: Zero-based index of the next Stage 1 station to extract
            (integer ``>= 0``).
        sensor_idx: Zero-based index of the next Stage 2 sensor row to extract
            (integer ``>= 0``).
        page_idx: One-based OpenAQ API page index for the current sensor
            (integer ``>= 1``).
        weather_station_idx: Zero-based index of the next Stage 5 station to
            enrich with meteorological data (integer ``>= 0``).

    Raises:
        ValueError: In ``__post_init__`` if any field is not an integer
            (booleans rejected) or violates its lower bound (``station_idx >= 0``,
            ``sensor_idx >= 0``, ``page_idx >= 1``, ``weather_station_idx >= 0``).
    """

    station_idx: int = 0
    sensor_idx: int = 0
    page_idx: int = 1
    weather_station_idx: int = 0

    def __post_init__(self) -> None:
        """Validate integer types and lower bounds for all checkpoint indices."""
        _validate_int_bound("station_idx", self.station_idx, min_value=0)
        _validate_int_bound("sensor_idx", self.sensor_idx, min_value=0)
        _validate_int_bound("page_idx", self.page_idx, min_value=1)
        _validate_int_bound(
            "weather_station_idx", self.weather_station_idx, min_value=0
        )


class CheckpointManager:
    """Manages atomic JSON checkpoint loading, updating, and resetting.

    Attributes:
        checkpoint_file: Path to the JSON checkpoint file.
        state: Current immutable ``ETLState`` snapshot.
    """

    def __init__(self, checkpoint_file: Path) -> None:
        """Initialize the manager and load any existing JSON checkpoint.

        Args:
            checkpoint_file: Destination path for the JSON checkpoint file.
        """
        self.checkpoint_file: Path = Path(checkpoint_file)
        self.state: ETLState = ETLState()
        self.load()

    def load(self) -> ETLState:
        """Load checkpoint state from JSON, falling back to defaults on corruption.

        Older checkpoint JSON files that omit ``weather_station_idx`` default
        that field to ``0``. Corrupt or unreadable files log a warning and reset
        in-memory state to ``ETLState()``.

        Returns:
            The loaded (or fallback default) ``ETLState``.
        """
        if not self.checkpoint_file.exists():
            self.state = ETLState()
            return self.state

        try:
            raw_text = self.checkpoint_file.read_text(encoding="utf-8")
            data = json.loads(raw_text)
            if not isinstance(data, dict):
                raise ValueError(
                    f"Checkpoint JSON root must be an object, got {type(data).__name__}."
                )

            self.state = ETLState(
                station_idx=_validate_int_bound(
                    "station_idx", data.get("station_idx", 0), min_value=0
                ),
                sensor_idx=_validate_int_bound(
                    "sensor_idx", data.get("sensor_idx", 0), min_value=0
                ),
                page_idx=_validate_int_bound(
                    "page_idx", data.get("page_idx", 1), min_value=1
                ),
                weather_station_idx=_validate_int_bound(
                    "weather_station_idx",
                    data.get("weather_station_idx", 0),
                    min_value=0,
                ),
            )
            logger.info(
                "Loaded checkpoint from %s (station_idx=%d, sensor_idx=%d, page_idx=%d, weather_station_idx=%d)",
                self.checkpoint_file,
                self.state.station_idx,
                self.state.sensor_idx,
                self.state.page_idx,
                self.state.weather_station_idx,
            )
        except (OSError, json.JSONDecodeError, TypeError, ValueError) as exc:
            logger.warning(
                "Could not load checkpoint file %s (%s); falling back to defaults.",
                self.checkpoint_file,
                exc,
            )
            self.state = ETLState()

        return self.state

    def save(self) -> None:
        """Persist the current ``ETLState`` atomically via a sibling temp file.

        Raises:
            OSError: If creating the parent directory, writing the temporary
                file, or atomically replacing the checkpoint file fails.
        """
        self.checkpoint_file.parent.mkdir(parents=True, exist_ok=True)
        tmp_path: Path | None = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=self.checkpoint_file.parent,
                prefix=f".{self.checkpoint_file.name}.",
                suffix=".tmp",
                delete=False,
            ) as tmp_file:
                tmp_path = Path(tmp_file.name)
                json.dump(asdict(self.state), tmp_file, indent=2)
                tmp_file.write("\n")
                tmp_file.flush()
                os.fsync(tmp_file.fileno())
            tmp_path.replace(self.checkpoint_file)
            logger.debug("Saved checkpoint to %s: %s", self.checkpoint_file, self.state)
        except BaseException:
            if tmp_path is not None:
                tmp_path.unlink(missing_ok=True)
            raise

    def update_station(self, idx: int) -> None:
        """Update ``station_idx`` and persist atomically.

        Args:
            idx: Zero-based index of the next Stage 1 station to process.

        Raises:
            ValueError: If ``idx`` is not an integer (booleans rejected) or
                ``idx < 0``.
            OSError: If persisting the updated checkpoint fails.
        """
        self.state = replace(self.state, station_idx=idx)
        self.save()

    def update_sensor(self, idx: int, page_idx: int = 1) -> None:
        """Update ``sensor_idx`` and ``page_idx`` and persist atomically.

        Args:
            idx: Zero-based index of the next Stage 2 sensor to process.
            page_idx: One-based page index for that sensor (default: 1).

        Raises:
            ValueError: If ``idx < 0``, ``page_idx < 1``, or either value is
                not an integer (booleans rejected).
            OSError: If persisting the updated checkpoint fails.
        """
        self.state = replace(self.state, sensor_idx=idx, page_idx=page_idx)
        self.save()

    def update_page(self, page_idx: int) -> None:
        """Update ``page_idx`` and persist atomically.

        Args:
            page_idx: One-based index of the next page to fetch.

        Raises:
            ValueError: If ``page_idx`` is not an integer (booleans rejected)
                or ``page_idx < 1``.
            OSError: If persisting the updated checkpoint fails.
        """
        self.state = replace(self.state, page_idx=page_idx)
        self.save()

    def update_weather_station(self, idx: int) -> None:
        """Update ``weather_station_idx`` and persist atomically.

        Args:
            idx: Zero-based index of the next Stage 5 station to enrich.

        Raises:
            ValueError: If ``idx`` is not an integer (booleans rejected) or
                ``idx < 0``.
            OSError: If persisting the updated checkpoint fails.
        """
        self.state = replace(self.state, weather_station_idx=idx)
        self.save()

    def reset_all(self) -> None:
        """Reset all checkpoint indices to default values and persist atomically.

        Raises:
            OSError: If persisting the reset checkpoint fails.
        """
        self.state = ETLState()
        self.save()
