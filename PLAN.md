# Air Data Quality Extraction — Refactor & Open-Meteo Enrichment Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use `superpowers:subagent-driven-development` (recommended) or `superpowers:executing-plans` to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Refactor the OpenAQ air-quality ETL pipeline to full `AGENTS.md` compliance (TOML-only configuration, `src/air_data/` package layout, `results/` outputs, fail-fast startup validation, complete docstrings, automated tests), fix Stage 1/2/4 defects (duplicate location calls, resume/pagination bugs, pollutant unit mixing), and add Stage 5 hourly ERA5 meteorological enrichment via Open-Meteo using zero external runtime packages.

**Architecture:** Pure Python 3.11+ standard-library package under `src/air_data/` anchored by `pyproject.toml` and configured exclusively through `configs/pipeline.toml` via `tomllib`. Pure domain logic (unit-slugging, wide pivoting, hourly UTC aggregation, date-range chunking, weather left-join) is isolated from CSV I/O and behind `typing.Protocol` HTTP client boundaries (`OpenAQClient`, `OpenMeteoClient`) so all unit and CLI tests run offline with `pytest` and `tmp_path`.

**Tech Stack:** Python 3.11+ standard library (`tomllib`, `http.client`, `urllib.parse`, `csv`, `json`, `dataclasses`, `pathlib`, `argparse`, `logging`, `datetime`), `pytest` (dev/testing only; zero third-party runtime dependencies).

**Spec:** Embedded below in **Design Specification** (self-contained per user preference).

---

## Design Specification

### Intent & Scope
- **Why:** Replace legacy `.vars/` references with `results/`, eliminate all hardcoded paths and magic numbers in favor of `configs/pipeline.toml`, enforce fail-fast startup checks for required credentials/station inputs, prevent silent scientific corruption from averaging mixed pollutant units, and enrich hourly station observations with matched ERA5 weather variables.
- **Non-goals:** Real-time / sub-5-day weather forecasting (Open-Meteo ERA5 ~5-day archive lag is accepted); automatic volumetric-to-mass gas unit conversion (`ppm` ↔ `µg/m³`); external runtime dependencies (`pandas`, `requests`, `openmeteo-requests`).
- **Anti-goals:** Hardcoding paths or numbers in `src/`; mutating upstream stage CSVs; leaking `openaq-key.txt` into logs, snapshots, or git; silently skipping failed sensors or averaging incompatible units.

### Approach Decision
- **Chosen — Pure-Stdlib, Zero-Dependency Package:** Uses only Python 3.11+ stdlib at runtime (`tomllib`, `http.client`, `csv`, `json`) and already-installed `pytest` for tests. Works offline on Python 3.14 with `PYTHONPATH=src python -m air_data ...` or offline editable link `pip install --no-build-isolation --no-deps -e .`.
- **Rejected — `httpx`/`requests` hybrid or `pandas` + `openmeteo-requests`:** Adds external installs not present in the environment for simple HTTPS JSON GET requests and streaming CSV transforms.

### Target Repository Layout
```text
air-data/
├── .gitignore
├── PLAN.md
├── README.md
├── USAGE.md
├── pyproject.toml                  # Project root anchor; zero runtime deps; pytest dev extra
├── configs/
│   ├── pipeline.toml               # Single source of truth for ALL paths, endpoints, limits, units, weather vars
│   ├── openaq-key.txt              # Moved from repo root (gitignored; optional if OPENAQ_API_KEY is set)
│   └── stations.txt                # Moved from repo root (one station ID per line; blank/# comments ignored)
├── results/                        # Configured via configs/pipeline.toml (never hardcoded in src/)
│   ├── etl_checkpoint.json
│   ├── etl_requests.log
│   ├── resolved_config.json        # Non-secret config snapshot + observed Open-Meteo hourly_units
│   ├── sensor_list.csv             # Stage 1
│   ├── sensor_values.csv           # Stage 2
│   ├── sensor_values_wide.csv      # Stage 3 (unit-tagged columns)
│   ├── sensor_values_collapsed.csv # Stage 4 (hourly UTC averages per station, unit-tagged)
│   └── sensor_values_enriched.csv  # Stage 5 (Stage 4 + Open-Meteo ERA5 hourly meteorology)
├── src/air_data/
│   ├── __init__.py
│   ├── __main__.py
│   ├── cli.py
│   ├── config.py
│   ├── extractors.py
│   ├── models.py
│   ├── openaq_client.py
│   ├── state.py
│   ├── time_utils.py
│   ├── transformers.py
│   ├── weather.py
│   └── weather_client.py
└── tests/
    ├── conftest.py
    ├── test_cli.py
    ├── test_config.py
    ├── test_extractors.py
    ├── test_openaq_client.py
    ├── test_state.py
    ├── test_time_utils.py
    ├── test_transformers.py
    ├── test_weather.py
    └── test_weather_client.py
```

Legacy root files `client.py`, `config.py`, `extractors.py`, `main.py`, `state_manager.py`, `transformers.py`, and `utils.py` are removed in Task 8 after `src/air_data/` passes all checks. Existing files in `results/` are left untouched during implementation.

### `configs/pipeline.toml` Contract (All Keys Required; No Hidden Defaults)
```toml
[paths]
output_dir = "results"
api_key_file = "configs/openaq-key.txt"
stations_file = "configs/stations.txt"
checkpoint_file = "etl_checkpoint.json"
log_file = "etl_requests.log"
config_snapshot_file = "resolved_config.json"
sensor_list_file = "sensor_list.csv"
sensor_values_file = "sensor_values.csv"
sensor_values_wide_file = "sensor_values_wide.csv"
sensor_values_collapsed_file = "sensor_values_collapsed.csv"
sensor_values_enriched_file = "sensor_values_enriched.csv"

[openaq]
api_host = "api.openaq.org"
api_key_env_var = "OPENAQ_API_KEY"
timeout_seconds = 30.0
request_delay_seconds = 4.0
page_limit = 1000
max_pages_per_sensor = 500
days_per_month = 30
days_per_year = 365

[transform]
pollutants = ["co", "no", "no2", "nox", "o3", "so2", "pm10", "pm25"]
round_decimals = 4
csv_encoding = "utf-8-sig"

[weather]
api_host = "archive-api.open-meteo.com"
api_path = "/v1/archive"
timezone = "GMT"
wind_speed_unit = "ms"
hourly_variables = [
    "temperature_2m",
    "relative_humidity_2m",
    "wind_speed_10m",
    "wind_direction_10m",
    "surface_pressure",
    "dew_point_2m",
    "precipitation",
    "shortwave_radiation",
    "cloud_cover",
]
chunk_days = 365
request_delay_seconds = 0.5
timeout_seconds = 30.0
max_retries = 3
retry_backoff_seconds = 2.0
```

### Data Schemas & Unit Rules
- **Stage 1 (`sensor_list.csv`)**: `station_id,station_name,station_longitude,station_latitude,sensor_id,sensor_pollutant,sensor_unit`
- **Stage 2 (`sensor_values.csv`)**: Stage 1 columns + `sensor_value,sensor_timestamp` (UTC ISO `YYYY-MM-DDTHH:MM:SS`, no trailing `Z`)
- **Unit-tagged column rule (`make_pollutant_column(pollutant, unit)`)**:
  - Lowercase `pollutant`, replace non-`[a-z0-9]` runs with `_`, strip `_`.
  - Normalize `unit`: `µ`/`μ` → `u`, `²` → `2`, `³` → `3`, `%` → `pct`, lowercase, non-`[a-z0-9]` runs → `_`, strip `_` (fallback `"unknown"` if empty).
  - Join as `f"{pollutant_slug}_{unit_slug}"` (e.g., `co_ppm`, `co_ppb`, `o3_ug_m3`, `o3_ppm`, `pm25_ug_m3`).
  - If `transform.pollutants` is empty `[]`, include every discovered `(pollutant, unit)`; if non-empty, filter by base pollutant name while still splitting distinct units into separate columns.
- **Stage 3 (`sensor_values_wide.csv`)**: `station_id,station_name,station_longitude,station_latitude,sensor_id,<auto-discovered unit-tagged pollutant columns>,sensor_timestamp`
- **Stage 4 (`sensor_values_collapsed.csv`)**: `station_id,station_name,station_longitude,station_latitude,sensor_timestamp,<auto-discovered unit-tagged pollutant columns>` — floored UTC hour (`YYYY-MM-DDTHH:00:00`), averaged independently per unit-tagged column, rounded to `transform.round_decimals`, sorted by `(station_id, sensor_timestamp)`.
- **Stage 5 (`sensor_values_enriched.csv`)**: Stage 4 columns + `weather.hourly_variables` in TOML order, left-joined on `(station_id, floored_utc_hour)`. Missing/lagged ERA5 values (`null`) or skipped invalid station coordinates produce `""`. Observed Open-Meteo `hourly_units` are recorded in `results/resolved_config.json`.

---

## Global Constraints
- Python `>= 3.11`; **zero third-party runtime dependencies** (`pytest` for tests only).
- Every module in `src/air_data/` starts with `from __future__ import annotations`, has full modern type annotations, and documents public functions/classes/modules with concise Google-style docstrings stating CSV schemas, physical units, and assumptions.
- Immutable containers use `@dataclass(frozen=True, slots=True)`.
- Zero hardcoded paths, hosts, delays, page limits, rounding precisions, or variable lists inside `src/air_data/`; every parameter comes from TOML and fails loudly if missing or out of bounds.
- Dynamic project root resolved via locating `pyproject.toml`; relative paths in TOML are anchored to that root, never CWD.
- Module-scoped `logger = logging.getLogger(__name__)` with lazy `%`-formatting; logging configured once in `cli.py`; zero stray `print()` calls.
- Upstream stage CSVs are immutable; Stage 5 never modifies `sensor_values_collapsed.csv`.
- **Git note:** Repository is not currently initialized as a git repo. Before running any optional `git commit` step, ensure `.gitignore` is in place so `configs/openaq-key.txt` and `results/` are never committed.

## Review Focus
1. **Mixed pollutant units & Unicode unit strings** (`co` in `ppm` + `ppb`, `o3` in `µg/m³`/`μg/m³` + `ppm`, empty unit) must map deterministically to separate ASCII columns (`co_ppm`, `co_ppb`, `o3_ug_m3`, `o3_ppm`, `co_unknown`) and never average across units → pinned in **Task 6**.
2. **Stage 2 resume on `sensor_idx=0, page_idx>1` and pagination > 99 pages** must append without truncating `sensor_values.csv`, continue past page 99 up to `max_pages_per_sensor`, stop cleanly when `len(results) < page_limit` or empty, and preserve exact `(sensor_idx, page_idx)` on mid-run API failure → pinned in **Task 5**.
3. **Startup preflight & strict TOML validation** must fail fast before writing outputs or making HTTP calls if `OPENAQ_API_KEY` + `configs/openaq-key.txt` are both missing/empty, `configs/stations.txt` is missing/empty, or any TOML key is missing/invalid; valid `OPENAQ_API_KEY` env var must succeed without `configs/openaq-key.txt` → pinned in **Task 2** and **Task 8**.
4. **Open-Meteo multi-year chunking, retries, ERA5 lag nulls, and bad coordinates** must chunk spans by `chunk_days`, retry 429/5xx with backoff, map JSON `null` to `""`, align `YYYY-MM-DDTHH:MM` to `YYYY-MM-DDTHH:00:00`, and log/skip rows with invalid coordinates without crashing → pinned in **Task 4** and **Task 7**.
5. **CWD independence & Windows UTF-8 BOM CSV handling** must resolve relative TOML paths from `pyproject.toml` regardless of current working directory and read/write `utf-8-sig` CSVs with accented station names (`Félix Osores`, `Epigmenio González`) and `µg/m³` without `\ufeff` header corruption → pinned in **Task 2**, **Task 6**, and **Task 8**.

---

### Task 1: Project Scaffolding, Packaging, `.gitignore`, and TOML Config

**Files:**
- Create: `pyproject.toml`
- Create: `.gitignore`
- Create: `configs/pipeline.toml`
- Move: `openaq-key.txt` → `configs/openaq-key.txt`
- Move: `stations.txt` → `configs/stations.txt`
- Create: `src/air_data/__init__.py`
- Create: `tests/conftest.py`
- Test: `tests/test_scaffold.py`

**Interfaces:**
- Produces: `pyproject.toml` (root anchor, `src/` package layout, `air-data` script entry `air_data.cli:main`), `configs/pipeline.toml` (all keys from Design Specification), `tests/conftest.py` helper `write_test_project(tmp_path: Path, overrides: dict[str, Any] | None = None) -> tuple[Path, Path]` returning `(project_root, config_path)`.

- [ ] **Step 1: Create `pyproject.toml`, `.gitignore`, `configs/pipeline.toml`, move input files, and create `src/air_data/__init__.py`**
  - `pyproject.toml`: `setuptools.build_meta` backend, `name = "air-data"`, `requires-python = ">=3.11"`, `dependencies = []`, `[project.optional-dependencies] dev = ["pytest>=8.0"]`, `[tool.setuptools.packages.find] where = ["src"]`, `[tool.pytest.ini_options] pythonpath = ["src"]`, `testpaths = ["tests"]`.
  - `.gitignore`: ignore `configs/openaq-key.txt`, `results/`, `__pycache__/`, `*.pyc`, `.pytest_cache/`, `*.egg-info/`, `.venv/`.
  - `configs/pipeline.toml`: exact TOML from Design Specification.
  - Move `openaq-key.txt` → `configs/openaq-key.txt` and `stations.txt` → `configs/stations.txt` without modifying their contents.
  - `src/air_data/__init__.py`: module docstring, `from __future__ import annotations`, `__all__ = ["__version__"]`, `__version__ = "0.2.0"`.

- [ ] **Step 2: Create `tests/conftest.py` and `tests/test_scaffold.py`**
```python
def test_pipeline_toml_has_all_required_sections():
    with open(Path("configs/pipeline.toml"), "rb") as f:
        data = tomllib.load(f)
    assert set(data.keys()) == {"paths", "openaq", "transform", "weather"}
    assert data["paths"]["output_dir"] == "results"
    assert len(data["weather"]["hourly_variables"]) == 9
```

- [ ] **Step 3: Run tests to verify scaffolding**
Run: `pytest tests/test_scaffold.py -v`
Expected: PASS (1 passed) and `PYTHONPATH=src python -c "import air_data; print(air_data.__version__)"` prints `0.2.0`.

---

### Task 2: Typed Configuration, Root Discovery, Startup Preflight & Snapshot

**Files:**
- Create: `src/air_data/models.py`
- Create: `src/air_data/config.py`
- Test: `tests/test_config.py`

**Interfaces:**
- Consumes: `pyproject.toml` anchor, `configs/pipeline.toml`.
- Produces in `src/air_data/models.py`:
  - `@dataclass(frozen=True, slots=True) class StartupInputs: api_key: str; station_ids: tuple[str, ...]`
  - `@dataclass(frozen=True, slots=True) class WeatherSeries: records_by_hour: dict[str, dict[str, float | None]]; units: dict[str, str]`
  - `@dataclass(frozen=True, slots=True) class StationDateSpan: station_id: str; latitude: float; longitude: float; start_date: date; end_date: date`
  - `class OpenAQClientProtocol(Protocol):` with `get_location(self, location_id: str) -> dict[str, Any]` and `get_sensor_measurements(self, sensor_id: str, *, page: int, limit: int, datetime_from: str | None = None, datetime_to: str | None = None) -> tuple[dict[str, Any], list[dict[str, Any]]]`
  - `class WeatherClientProtocol(Protocol):` with `fetch_hourly(self, latitude: float, longitude: float, start_date: date, end_date: date, hourly_variables: Sequence[str], *, timezone: str, wind_speed_unit: str) -> WeatherSeries`
- Produces in `src/air_data/config.py`:
  - Frozen slotted dataclasses: `PathsConfig`, `OpenAQConfig`, `TransformConfig`, `WeatherConfig`, `PipelineConfig` (containing `project_root: Path`, `config_path: Path`, `paths`, `openaq`, `transform`, `weather`).
  - `find_project_root(start: Path | None = None) -> Path` (walks parents for `pyproject.toml`; raises `FileNotFoundError` if not found).
  - `resolve_config_path(config_arg: Path, project_root: Path) -> Path` (absolute as-is; else existing relative path; else anchored to `project_root`).
  - `load_config(config_path: Path, *, project_root: Path | None = None) -> PipelineConfig` (strict key & bounds validation; anchors all relative paths in `[paths]` to `project_root` and joins output filenames under `output_dir`).
  - `validate_startup_inputs(config: PipelineConfig, *, environ: Mapping[str, str] | None = None) -> StartupInputs` (checks `OPENAQ_API_KEY` env var first, then `api_key_file`; checks `stations_file` exists and has ≥1 non-blank, non-`#` ID; fails fast with actionable `FileNotFoundError`/`ValueError`).
  - `write_config_snapshot(config: PipelineConfig, *, stage: str, datetime_from: str | None, datetime_to: str | None, weather_units: Mapping[str, str] | None = None) -> Path` (serializes resolved config to `config.paths.config_snapshot_file`, explicitly excluding secrets).

- [ ] **Step 1: Write failing tests in `tests/test_config.py`**
```python
def test_load_config_anchors_paths_independently_of_cwd(tmp_path, monkeypatch): ...
def test_load_config_raises_on_missing_required_key(tmp_path): ...
def test_load_config_raises_on_invalid_bounds(tmp_path): ...  # page_limit <= 0, invalid wind_speed_unit
def test_validate_startup_inputs_accepts_env_var_without_key_file(tmp_path): ...
def test_validate_startup_inputs_fails_when_key_and_env_missing(tmp_path): ...
def test_validate_startup_inputs_fails_when_stations_missing_or_empty(tmp_path): ...
def test_validate_startup_inputs_ignores_comments_and_blank_lines(tmp_path): ...
def test_write_config_snapshot_omits_api_key_and_records_weather_units(tmp_path): ...
```

- [ ] **Step 2: Run tests to verify failure**
Run: `pytest tests/test_config.py -v`
Expected: FAIL (`ModuleNotFoundError: No module named 'air_data.config'`).

- [ ] **Step 3: Implement `src/air_data/models.py` and `src/air_data/config.py`**
  - Validate required sections/keys with helper `_require_key(table, section, key, expected_type)`.
  - Bounds checked: `timeout_seconds > 0`, `request_delay_seconds >= 0`, `page_limit > 0`, `max_pages_per_sensor > 0`, `days_per_month > 0`, `days_per_year > 0`, `round_decimals >= 0`, `chunk_days > 0`, `max_retries >= 0`, `retry_backoff_seconds >= 0`, `hourly_variables` non-empty, `wind_speed_unit in {"kmh", "ms", "mph", "kn"}`.
  - Normalize `transform.pollutants` to lowercase `tuple[str, ...]`.

- [ ] **Step 4: Run tests to verify pass**
Run: `pytest tests/test_config.py -v`
Expected: PASS (all 8 tests passed).

---

### Task 3: Pure Time Utilities & Atomic Checkpoint Manager

**Files:**
- Create: `src/air_data/time_utils.py`
- Create: `src/air_data/state.py`
- Test: `tests/test_time_utils.py`
- Test: `tests/test_state.py`

**Interfaces:**
- Produces in `src/air_data/time_utils.py`:
  - `parse_utc_timestamp(raw: str) -> datetime | None` (parses ISO timestamps with/without `Z`, space separator, microseconds, or `YYYY-MM-DDTHH:MM`; returns naive UTC `datetime`).
  - `floor_to_hour(dt: datetime) -> datetime`
  - `format_utc_iso(dt: datetime) -> str` (`YYYY-MM-DDTHH:MM:SS`)
  - `compute_relative_start_iso(*, now_utc: datetime, months: int | None, years: int | None, days_per_month: int, days_per_year: int) -> str | None` (returns `YYYY-MM-DDTHH:MM:SSZ` or `None`).
- Produces in `src/air_data/state.py`:
  - `@dataclass(frozen=True, slots=True) class ETLState: station_idx: int = 0; sensor_idx: int = 0; page_idx: int = 1; weather_station_idx: int = 0`
  - `class CheckpointManager:` initialized with `checkpoint_file: Path`, exposing `.state: ETLState`, `load() -> ETLState`, `save() -> None` (atomic write via sibling temp file + `Path.replace`), `update_station(idx: int) -> None`, `update_sensor(idx: int, page_idx: int = 1) -> None`, `update_page(page_idx: int) -> None`, `update_weather_station(idx: int) -> None`, `reset_all() -> None`. No legacy `.vars/` `.txt` fallback.

- [ ] **Step 1: Write failing tests in `tests/test_time_utils.py` and `tests/test_state.py`**
```python
def test_parse_utc_timestamp_handles_iso_z_space_microseconds_and_open_meteo(): ...
def test_floor_to_hour_and_format_utc_iso(): ...
def test_compute_relative_start_iso_uses_config_day_multipliers(): ...
def test_checkpoint_roundtrip_and_atomic_save(tmp_path): ...
def test_checkpoint_loads_older_json_without_weather_station_idx(tmp_path): ...
def test_checkpoint_reset_all_restores_defaults(tmp_path): ...
```

- [ ] **Step 2: Run tests to verify failure**
Run: `pytest tests/test_time_utils.py tests/test_state.py -v`
Expected: FAIL (`ModuleNotFoundError`).

- [ ] **Step 3: Implement `src/air_data/time_utils.py` and `src/air_data/state.py`**
  - Replace immutable `self.state` via `dataclasses.replace(...)` on every update.
  - Handle corrupt JSON gracefully by logging a warning and falling back to default `ETLState()`.

- [ ] **Step 4: Run tests to verify pass**
Run: `pytest tests/test_time_utils.py tests/test_state.py -v`
Expected: PASS.

---

### Task 4: Stdlib HTTP Clients (`OpenAQClient` & `OpenMeteoClient`)

**Files:**
- Create: `src/air_data/openaq_client.py`
- Create: `src/air_data/weather_client.py`
- Test: `tests/test_openaq_client.py`
- Test: `tests/test_weather_client.py`

**Interfaces:**
- Consumes: `WeatherSeries`, `OpenAQClientProtocol`, `WeatherClientProtocol` from `air_data.models`; `parse_utc_timestamp`, `floor_to_hour`, `format_utc_iso` from `air_data.time_utils`.
- Produces in `src/air_data/openaq_client.py`:
  - Exceptions: `OpenAQError`, `AuthenticationError(OpenAQError)`, `RateLimitError(OpenAQError)`, `OpenAQAPIError(OpenAQError)`.
  - `OpenAQClient(api_key: str, host: str, timeout_seconds: float, *, connection_factory: Callable[[str, float], Any] | None = None)` — context manager implementing `OpenAQClientProtocol`. Uses `urllib.parse.urlencode` for query parameters.
- Produces in `src/air_data/weather_client.py`:
  - Exceptions: `OpenMeteoError`, `OpenMeteoRateLimitError(OpenMeteoError)`, `OpenMeteoAPIError(OpenMeteoError)`.
  - `OpenMeteoClient(host: str, api_path: str, timeout_seconds: float, max_retries: int, retry_backoff_seconds: float, *, connection_factory: Callable[[str, float], Any] | None = None, sleep_fn: Callable[[float], None] = time.sleep)` — context manager implementing `WeatherClientProtocol`.

- [ ] **Step 1: Write failing tests in `tests/test_openaq_client.py` and `tests/test_weather_client.py`**
```python
def test_openaq_get_location_and_measurements_build_encoded_urls(): ...
def test_openaq_maps_401_403_429_and_500_to_typed_errors(): ...
def test_open_meteo_fetch_hourly_normalizes_utc_keys_and_preserves_units_and_nulls(): ...
def test_open_meteo_retries_on_429_and_503_with_exponential_backoff(): ...
def test_open_meteo_raises_rate_limit_error_after_exhausting_retries(): ...
```

- [ ] **Step 2: Run tests to verify failure**
Run: `pytest tests/test_openaq_client.py tests/test_weather_client.py -v`
Expected: FAIL (`ModuleNotFoundError`).

- [ ] **Step 3: Implement `src/air_data/openaq_client.py` and `src/air_data/weather_client.py`**
  - Both accept an injectable `connection_factory` (defaulting to `lambda host, timeout: http.client.HTTPSConnection(host, timeout=timeout)`) so tests never open sockets.
  - `OpenMeteoClient.fetch_hourly` aligns `hourly.time` entries (`YYYY-MM-DDTHH:MM`) to `format_utc_iso(floor_to_hour(dt))` (`YYYY-MM-DDTHH:00:00`), maps each requested variable list by index (preserving `None`), and extracts `hourly_units`.
  - Retry loop retries HTTP `429` and `5xx` and network `OSError` up to `max_retries`, sleeping `retry_backoff_seconds * (2 ** attempt)`.

- [ ] **Step 4: Run tests to verify pass**
Run: `pytest tests/test_openaq_client.py tests/test_weather_client.py -v`
Expected: PASS.

---

### Task 5: Stage 1 & Stage 2 Extractors (Bug-Fixed)

**Files:**
- Create: `src/air_data/extractors.py`
- Test: `tests/test_extractors.py`

**Interfaces:**
- Consumes: `PipelineConfig`, `OpenAQClientProtocol`, `CheckpointManager`, `parse_utc_timestamp`.
- Produces in `src/air_data/extractors.py`:
  - `SENSOR_LIST_COLUMNS: tuple[str, ...]`
  - `SENSOR_VALUES_COLUMNS: tuple[str, ...]`
  - `estimate_station_minutes(location_payload: Mapping[str, Any], *, request_delay_seconds: float, page_limit: int, datetime_from: str | None = None, datetime_to: str | None = None) -> float` (pure; takes already-fetched payload — eliminates duplicate `get_location()` call).
  - `extract_coordinates(location_payload: Mapping[str, Any]) -> tuple[float | str, float | str]` (prefers `coordinates.longitude`/`latitude`, falls back to `bounds[0]`/`bounds[1]`).
  - `extract_sensor_list(config: PipelineConfig, checkpoint: CheckpointManager, client: OpenAQClientProtocol, station_ids: Sequence[str], *, datetime_from: str | None = None, datetime_to: str | None = None, sleep_fn: Callable[[float], None] = time.sleep) -> float`
  - `extract_sensor_values(config: PipelineConfig, checkpoint: CheckpointManager, client: OpenAQClientProtocol, *, datetime_from: str | None = None, datetime_to: str | None = None, sleep_fn: Callable[[float], None] = time.sleep) -> None`

- [ ] **Step 1: Write failing tests in `tests/test_extractors.py`**
```python
def test_extract_sensor_list_calls_get_location_once_per_station(tmp_path): ...
def test_extract_sensor_list_resumes_from_checkpoint_without_truncating(tmp_path): ...
def test_extract_sensor_values_resumes_sensor_zero_page_two_without_truncating(tmp_path): ...  # Review Focus #2
def test_extract_sensor_values_paginates_past_100_pages_and_stops_on_short_page(tmp_path): ...  # Review Focus #2
def test_extract_sensor_values_reads_bom_csv_via_dictreader(tmp_path): ...
def test_extract_sensor_values_preserves_checkpoint_on_api_error(tmp_path): ...  # Review Focus #2
```

- [ ] **Step 2: Run tests to verify failure**
Run: `pytest tests/test_extractors.py -v`
Expected: FAIL (`ModuleNotFoundError`).

- [ ] **Step 3: Implement `src/air_data/extractors.py`**
  - Stage 1: fetch `location_payload = client.get_location(station_id)` once; pass to `estimate_station_minutes(...)` and `extract_coordinates(...)`; write header only if `(not csv_path.exists()) or start_idx == 0`; append rows with `encoding=config.transform.csv_encoding` (UTF-8 without re-adding BOM on append: write header with `config.transform.csv_encoding`, append with `"utf-8"`).
  - Stage 2: read `sensor_list.csv` via `csv.DictReader` using `config.transform.csv_encoding`. Write header only when `(not csv_path.exists()) or (start_sensor_idx == 0 and start_page_idx == 1)`. Iterate `page` from `start_page` to `config.openaq.max_pages_per_sensor` inclusive; stop when `not results` or `len(results) < config.openaq.page_limit` or numeric `found <= page * config.openaq.page_limit`. Let `OpenAQError` propagate without advancing `sensor_idx` so resume retries the exact failed page.

- [ ] **Step 4: Run tests to verify pass**
Run: `pytest tests/test_extractors.py -v`
Expected: PASS.

---

### Task 6: Stage 3 & Stage 4 Unit-Safe Transformers

**Files:**
- Create: `src/air_data/transformers.py`
- Test: `tests/test_transformers.py`

**Interfaces:**
- Consumes: `PipelineConfig`, `parse_utc_timestamp`, `floor_to_hour`, `format_utc_iso`.
- Produces in `src/air_data/transformers.py`:
  - `make_pollutant_column(pollutant: str, unit: str) -> str`
  - `pivot_sensor_rows_to_wide(rows: Iterable[Mapping[str, str]], *, allowed_pollutants: Sequence[str]) -> tuple[list[str], list[dict[str, str]]]` (pure; returns `(fieldnames, wide_rows)`).
  - `collapse_wide_rows_hourly(rows: Iterable[Mapping[str, str]], pollutant_columns: Sequence[str], *, round_decimals: int) -> list[dict[str, str]]` (pure; averages each unit-tagged column independently per `(station, floored_utc_hour)` and sorts by `(station_id, sensor_timestamp)`).
  - `convert_sensor_values_to_wide(config: PipelineConfig) -> Path`
  - `collapse_sensor_values_wide(config: PipelineConfig) -> Path`

- [ ] **Step 1: Write failing tests in `tests/test_transformers.py`**
```python
def test_make_pollutant_column_normalizes_unicode_and_unknown_units(): ...  # µg/m³, μg/m³, %, "", spaces (Review Focus #1)
def test_pivot_and_collapse_never_mix_ppm_and_ppb_or_ug_m3(): ...           # Review Focus #1
def test_empty_allowed_pollutants_auto_discovers_all_future_pollutants(): ...
def test_collapse_hourly_rounds_using_config_precision_and_sorts_rows(): ...
def test_stage3_and_stage4_csv_roundtrip_preserves_accents_and_bom(tmp_path): ...  # Félix Osores, µg/m³ (Review Focus #5)
```

- [ ] **Step 2: Run tests to verify failure**
Run: `pytest tests/test_transformers.py -v`
Expected: FAIL (`ModuleNotFoundError`).

- [ ] **Step 3: Implement `src/air_data/transformers.py`**
  - Keep pure functions (`make_pollutant_column`, `pivot_sensor_rows_to_wide`, `collapse_wide_rows_hourly`) completely free of filesystem access; keep `convert_sensor_values_to_wide` and `collapse_sensor_values_wide` as thin CSV I/O wrappers using `config.transform.csv_encoding`.
  - Order discovered unit-tagged columns deterministically: base pollutant order from `allowed_pollutants` (when non-empty) then alphabetical by full column name.

- [ ] **Step 4: Run tests to verify pass**
Run: `pytest tests/test_transformers.py -v`
Expected: PASS.

---

### Task 7: Stage 5 Open-Meteo ERA5 Weather Enrichment

**Files:**
- Create: `src/air_data/weather.py`
- Test: `tests/test_weather.py`

**Interfaces:**
- Consumes: `PipelineConfig`, `StationDateSpan`, `WeatherSeries`, `WeatherClientProtocol`, `CheckpointManager`, `parse_utc_timestamp`, `floor_to_hour`, `format_utc_iso`.
- Produces in `src/air_data/weather.py`:
  - `chunk_date_range(start_date: date, end_date: date, chunk_days: int) -> list[tuple[date, date]]` (pure; inclusive, contiguous, non-overlapping).
  - `group_rows_by_station(rows: Sequence[Mapping[str, str]]) -> dict[str, list[dict[str, str]]]` (pure; deterministic sorted `station_id` order).
  - `compute_station_date_span(station_id: str, rows: Sequence[Mapping[str, str]]) -> StationDateSpan | None` (pure; parses float lat/lon and min/max UTC dates; returns `None` with warning if coordinates or timestamps are invalid).
  - `merge_weather_into_station_rows(rows: Sequence[Mapping[str, str]], weather_by_hour: Mapping[str, Mapping[str, float | None]], hourly_variables: Sequence[str]) -> list[dict[str, str]]` (pure left-join; `None`/missing → `""`).
  - `enrich_with_weather(config: PipelineConfig, checkpoint: CheckpointManager, weather_client: WeatherClientProtocol, *, sleep_fn: Callable[[float], None] = time.sleep) -> dict[str, str]` (reads `sensor_values_collapsed.csv`, writes `sensor_values_enriched.csv` station-by-station with checkpoint resume, leaves collapsed CSV untouched, returns observed `hourly_units`).

- [ ] **Step 1: Write failing tests in `tests/test_weather.py`**
```python
def test_chunk_date_range_splits_multi_year_spans_without_gaps_or_overlap(): ...  # Review Focus #4
def test_compute_station_date_span_returns_none_for_invalid_coordinates(): ...    # Review Focus #4
def test_merge_weather_maps_nulls_and_missing_hours_to_empty_strings(): ...       # Review Focus #4
def test_enrich_with_weather_chunks_queries_resumes_checkpoint_and_preserves_collapsed_csv(tmp_path): ...  # Review Focus #4
```

- [ ] **Step 2: Run tests to verify failure**
Run: `pytest tests/test_weather.py -v`
Expected: FAIL (`ModuleNotFoundError`).

- [ ] **Step 3: Implement `src/air_data/weather.py`**
  - Verify `sensor_values_collapsed.csv` exists (raise `FileNotFoundError` pointing to Stage 4).
  - Write header to `sensor_values_enriched.csv` only when `(not output_path.exists()) or start_idx == 0`.
  - For each station from `checkpoint.state.weather_station_idx`: compute `StationDateSpan`; if `None`, log warning and write rows with empty weather columns; otherwise query `weather_client.fetch_hourly(...)` per chunk from `chunk_date_range(..., config.weather.chunk_days)` sleeping `config.weather.request_delay_seconds` between requests, merge records, append station rows, and `checkpoint.update_weather_station(idx + 1)`.
  - Return merged `observed_units` dict from Open-Meteo responses.

- [ ] **Step 4: Run tests to verify pass**
Run: `pytest tests/test_weather.py -v`
Expected: PASS.

---

### Task 8: CLI Entry Point, Legacy Cleanup, Documentation & Verification

**Files:**
- Create: `src/air_data/cli.py`
- Create: `src/air_data/__main__.py`
- Delete: `client.py`, `config.py`, `extractors.py`, `main.py`, `state_manager.py`, `transformers.py`, `utils.py`
- Modify: `README.md`
- Modify: `USAGE.md`
- Test: `tests/test_cli.py`

**Interfaces:**
- Consumes: `config.py`, `state.py`, `openaq_client.py`, `weather_client.py`, `extractors.py`, `transformers.py`, `weather.py`, `time_utils.py`.
- Produces in `src/air_data/cli.py`:
  - `configure_logging(level: str, log_file: Path | None = None) -> None`
  - `build_parser() -> argparse.ArgumentParser` — flags: `--config` (required `Path`), `--stage` (`all`, `extract-list`, `extract-values`, `convert-wide`, `collapse-wide`, `enrich-weather`; default `all`), mutually exclusive `--months`/`--years`/`--datetime-from`, `--datetime-to`, `--reset-checkpoint`, `--log-level` (`DEBUG`, `INFO`, `WARNING`, `ERROR`; default `INFO`), with clear epilog examples.
  - `run_pipeline(config: PipelineConfig, startup: StartupInputs, *, stage: str, datetime_from: str | None, datetime_to: str | None, reset_checkpoint: bool, openaq_client_factory=..., weather_client_factory=...) -> Path` (injectable factories for offline CLI tests; writes `resolved_config.json` snapshot).
  - `main(argv: Sequence[str] | None = None) -> int` — runs startup preflight (`load_config` + `validate_startup_inputs`) immediately before creating outputs or calling any API; catches `(OSError, ValueError, OpenAQError, OpenMeteoError)` → `raise SystemExit(f"error: {exc}") from exc`; handles `KeyboardInterrupt` by saving checkpoint and returning `130`; returns `0` on success.
- Produces in `src/air_data/__main__.py`: `raise SystemExit(main())`.

- [ ] **Step 1: Write failing tests in `tests/test_cli.py`**
```python
def test_build_parser_accepts_all_stages_and_rejects_conflicting_date_flags(): ...
def test_main_fails_fast_when_key_or_stations_missing(tmp_path): ...              # Review Focus #3
def test_main_executes_full_5_stage_pipeline_with_fake_clients_and_writes_snapshot(tmp_path, monkeypatch): ...
def test_main_works_from_different_cwd(tmp_path, monkeypatch): ...                # Review Focus #5
def test_main_enrich_weather_stage_runs_independently(tmp_path, monkeypatch): ...
```

- [ ] **Step 2: Run tests to verify failure**
Run: `pytest tests/test_cli.py -v`
Expected: FAIL (`ModuleNotFoundError`).

- [ ] **Step 3: Implement `src/air_data/cli.py` and `src/air_data/__main__.py`**
  - Ensure module docstring in `cli.py` and `__init__.py` clearly explains all 5 stages, prerequisites (`configs/openaq-key.txt` or `OPENAQ_API_KEY`, `configs/stations.txt`, `configs/pipeline.toml`), outputs in `results/`, and example invocations.

- [ ] **Step 4: Remove legacy root `.py` files and update `README.md` & `USAGE.md`**
  - Delete obsolete root files: `client.py`, `config.py`, `extractors.py`, `main.py`, `state_manager.py`, `transformers.py`, `utils.py`.
  - Update `README.md` (English) and `USAGE.md` (Spanish) to reflect: `src/air_data/` layout, `configs/pipeline.toml`, `configs/openaq-key.txt`, `configs/stations.txt`, `results/` outputs, zero `.vars/` references, unit-tagged columns, Stage 5 (`enrich-weather`) Open-Meteo ERA5 variables, and exact `python -m air_data --config configs/pipeline.toml` commands.

- [ ] **Step 5: Run full verification suite & `AGENTS.md` compliance audit**
Run:
```powershell
pytest -v
PYTHONPATH=src python -m air_data --help
Select-String -Path src\air_data\*.py, README.md, USAGE.md -Pattern "\.vars|print\("
```
Expected:
- `pytest -v`: ALL tests PASS (zero skipped/failed).
- `python -m air_data --help`: exits `0` showing all 6 `--stage` choices (`all`, `extract-list`, `extract-values`, `convert-wide`, `collapse-wide`, `enrich-weather`) and usage examples.
- `Select-String`: zero `.vars` or `print(` matches in `src/air_data/`, `README.md`, or `USAGE.md`.
- Confirm every module in `src/air_data/` starts with `from __future__ import annotations`, uses `logging.getLogger(__name__)`, and contains no hardcoded paths or magic numbers.
