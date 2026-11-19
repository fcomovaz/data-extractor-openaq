# `air-data` — OpenAQ & Open-Meteo ERA5 ETL Pipeline

Reproducible, zero-dependency Python 3.11+ ETL pipeline that extracts OpenAQ v3 air-quality measurements, pivots and aggregates them safely by physical unit into UTC hourly series, and enriches station observations with Open-Meteo ERA5 hourly meteorology.

## Repository Layout

```text
air-data/
├── .gitignore                        # Excludes secrets, results/, caches, and build artifacts
├── AGENTS.md                         # Engineering and scientific reproducibility guidelines
├── PLAN.md                           # Historical refactor implementation plan
├── README.md                         # Project documentation
├── pyproject.toml                    # Package metadata, root anchor, scripts, and pytest config
├── configs/
│   ├── pipeline.toml                 # Single source of truth for all 32 pipeline settings
│   ├── openaq-key.txt                # OpenAQ API key (gitignored; optional if env var is set)
│   └── stations.txt                  # One OpenAQ station ID per line (# comments/blanks ignored)
├── results/                          # Runtime outputs, checkpoints, logs, and snapshot (gitignored)
│   ├── etl_checkpoint.json           # Atomic resume state across Stages 1, 2, and 5
│   ├── etl_requests.log              # Structured UTF-8 execution log
│   ├── resolved_config.json          # Secret-free run snapshot + observed weather_units
│   ├── sensor_list.csv               # Stage 1 output
│   ├── sensor_values.csv             # Stage 2 output
│   ├── sensor_values_wide.csv        # Stage 3 output
│   ├── sensor_values_collapsed.csv   # Stage 4 output
│   └── sensor_values_enriched.csv    # Stage 5 output
├── src/air_data/
│   ├── __init__.py                   # Package metadata and version
│   ├── __main__.py                   # Module entry point (python -m air_data)
│   ├── cli.py                        # Argument parser, logging setup, and 5-stage orchestrator
│   ├── config.py                     # Strict TOML parser, path anchoring, preflight, and snapshots
│   ├── extractors.py                 # Stages 1–2: OpenAQ location and measurement extraction
│   ├── models.py                     # Immutable domain dataclasses and client protocols
│   ├── openaq_client.py              # Stdlib HTTPS client for OpenAQ v3
│   ├── state.py                      # Atomic JSON checkpoint manager
│   ├── time_utils.py                 # UTC parsing, hour flooring, and relative date windows
│   ├── transformers.py               # Stages 3–4: unit-safe wide pivoting and hourly collapse
│   ├── weather.py                    # Stage 5: chunked ERA5 lookup and left-join enrichment
│   └── weather_client.py             # Stdlib HTTPS client for Open-Meteo archive with retries
└── tests/                            # Offline automated test suite (pytest)
    ├── conftest.py
    ├── test_cli.py
    ├── test_config.py
    ├── test_extractors.py
    ├── test_openaq_client.py
    ├── test_scaffold.py
    ├── test_state.py
    ├── test_time_utils.py
    ├── test_transformers.py
    ├── test_weather.py
    └── test_weather_client.py
```

## Setup & Execution

### Prerequisites & Installation

- **Python 3.11+**: Uses only the Python standard library at runtime (`dependencies = []` in `pyproject.toml`). `pytest>=8.0` is an optional `[dev]` dependency for running tests.
- **Offline editable install:**

```powershell
# Runtime package only (registers the `air-data` console script)
pip install --no-build-isolation --no-deps -e .

# Include dev/test extra (requires pytest installed in the environment when offline)
pip install --no-build-isolation --no-deps -e ".[dev]"
```

### Invocation (`python -m air_data` vs `air-data`)

Run the pipeline either as an installed package/console script or directly from source with `PYTHONPATH=src`:

```powershell
# Installed editable package (module or console script)
python -m air_data --config configs/pipeline.toml
air-data --config configs/pipeline.toml

# Without installing (PowerShell)
$env:PYTHONPATH = "src"
python -m air_data --config configs/pipeline.toml
```

```bash
# Without installing (POSIX shell)
PYTHONPATH=src python -m air_data --config configs/pipeline.toml
```

- **Why `python -m air_data` (or `PYTHONPATH=src`) instead of `python -m src.air_data`:** `pyproject.toml` configures `[tool.setuptools.packages.find] where = ["src"]`, making `air_data` the top-level package while `src/` is a source-layout container (not a Python package). All modules import `air_data.*` directly, so `python -m src.air_data` fails with `ModuleNotFoundError: No module named 'air_data'` unless `src` is on `sys.path` or installed.
- **CWD-independent execution:** Once invoked, `config.py` locates `pyproject.toml` via module path and anchors relative `[paths]` entries independently of the caller's working directory.

### Fail-Fast Startup Preflight

Before creating `results/` artifacts or issuing HTTP calls, `cli.py` validates configuration, credentials, and station targets:

1. **TOML Validation:** All 32 keys in `configs/pipeline.toml` must be present, correctly typed, and within valid bounds.
2. **OpenAQ API Key:** Checks the environment variable named by `openaq.api_key_env_var` (`OPENAQ_API_KEY` by default) first; if unset or blank, reads `paths.api_key_file` (`configs/openaq-key.txt`, UTF-8/BOM-safe, whitespace-trimmed). Aborts immediately if neither yields a non-empty key.
3. **Station Targets:** Reads `paths.stations_file` (`configs/stations.txt`, UTF-8/BOM-safe), stripping inline `#` comments and ignoring blank or `#`-only lines. Aborts immediately if missing or empty.

## CLI Reference

```powershell
python -m air_data --config configs/pipeline.toml [--stage STAGE] [--months N | --years N | --datetime-from ISO] [--datetime-to ISO] [--reset-checkpoint] [--log-level LEVEL]
```

| Flag | Default | Rules & Behavior |
| :--- | :--- | :--- |
| `--config CONFIG` | *(required)* | Path to TOML config. Absolute paths are used as-is; relative paths resolve against **CWD first** (if found), otherwise against **`project_root`** (directory containing `pyproject.toml`). |
| `--stage STAGE` | `all` | One of `all`, `extract-list`, `extract-values`, `convert-wide`, `collapse-wide`, `enrich-weather`. |
| `--months N` | `None` | Mutually exclusive with `--years` and `--datetime-from`. Integer `> 0`; fixed lookback of `N * openaq.days_per_month` days from current UTC time (`YYYY-MM-DDTHH:MM:SSZ`). **Stages 1–2 only.** |
| `--years N` | `None` | Mutually exclusive with `--months` and `--datetime-from`. Integer `> 0`; fixed lookback of `N * openaq.days_per_year` days from current UTC time (`YYYY-MM-DDTHH:MM:SSZ`). **Stages 1–2 only.** |
| `--datetime-from ISO` | `None` | Mutually exclusive with `--months` and `--years`. Inclusive UTC ISO start timestamp (e.g., `2025-01-01T00:00:00Z`; naive strings assumed UTC). **Stages 1–2 only.** |
| `--datetime-to ISO` | `None` | Inclusive UTC ISO end timestamp (e.g., `2025-12-31T23:59:59Z`). Can combine with `--months`, `--years`, or `--datetime-from`; enforces `datetime_from <= datetime_to`. **Stages 1–2 only.** |
| `--reset-checkpoint` | `false` | Resets `station_idx=0`, `sensor_idx=0`, `page_idx=1`, and `weather_station_idx=0` in `paths.checkpoint_file` before running the selected stage. |
| `--log-level LEVEL` | `INFO` | One of `DEBUG`, `INFO`, `WARNING`, `ERROR`. Streams to `stderr` and appends UTF-8 logs to `paths.log_file` (`results/etl_requests.log`). |
| `-h`, `--help` | — | Prints parser usage (`prog="python -m air_data"`) and exits. Note: `air-data --help` displays the same `prog` string. |

> [!NOTE]
> Date filters (`--months`, `--years`, `--datetime-from`, `--datetime-to`) apply **only to Stages 1–2** (Stage 1 runtime estimates and Stage 2 OpenAQ measurement queries). Stages 3–5 process existing CSV rows, and Stage 5 derives Open-Meteo archive spans from Stage 4 timestamps.

### Exit Codes

| Code | Meaning |
| :--- | :--- |
| `0` | Pipeline completed successfully (or `--help`). |
| `2` | Invalid CLI arguments (`argparse` error, such as missing `--config` or combining mutually exclusive start flags). |
| `130` | Interrupted via `Ctrl+C` (`KeyboardInterrupt`); checkpoint is saved atomically before exiting. |
| Non-zero (`1`) | Fatal operational error (`OSError`, `ValueError`, `OpenAQError`, or `OpenMeteoError`), emitting `error: <message>` to `stderr`. |

## Configuration (`configs/pipeline.toml`)

All **32 keys** across `[paths]`, `[openaq]`, `[transform]`, and `[weather]` are required with **no hidden defaults**—missing, mistyped, or out-of-range values fail startup validation immediately.

**Split path anchoring:** Relative `output_dir`, `api_key_file`, and `stations_file` resolve against `project_root`; the remaining 8 relative file paths resolve against `output_dir` (absolute paths are preserved unchanged).

| Section | Key | Default (`pipeline.toml`) | Type / Constraint | Purpose |
| :--- | :--- | :--- | :--- | :--- |
| `[paths]` | `output_dir` | `"results"` | non-empty `str` | Output directory (anchored to `project_root`). |
| `[paths]` | `api_key_file` | `"configs/openaq-key.txt"` | non-empty `str` | Fallback OpenAQ key file (anchored to `project_root`). |
| `[paths]` | `stations_file` | `"configs/stations.txt"` | non-empty `str` | Station ID list file (anchored to `project_root`). |
| `[paths]` | `checkpoint_file` | `"etl_checkpoint.json"` | non-empty `str` | Atomic JSON checkpoint file (anchored to `output_dir`). |
| `[paths]` | `log_file` | `"etl_requests.log"` | non-empty `str` | Persistent UTF-8 log file (anchored to `output_dir`). |
| `[paths]` | `config_snapshot_file` | `"resolved_config.json"` | non-empty `str` | Secret-free run snapshot JSON (anchored to `output_dir`). |
| `[paths]` | `sensor_list_file` | `"sensor_list.csv"` | non-empty `str` | Stage 1 CSV output (anchored to `output_dir`). |
| `[paths]` | `sensor_values_file` | `"sensor_values.csv"` | non-empty `str` | Stage 2 CSV output (anchored to `output_dir`). |
| `[paths]` | `sensor_values_wide_file` | `"sensor_values_wide.csv"` | non-empty `str` | Stage 3 CSV output (anchored to `output_dir`). |
| `[paths]` | `sensor_values_collapsed_file` | `"sensor_values_collapsed.csv"` | non-empty `str` | Stage 4 CSV output (anchored to `output_dir`). |
| `[paths]` | `sensor_values_enriched_file` | `"sensor_values_enriched.csv"` | non-empty `str` | Stage 5 CSV output (anchored to `output_dir`). |
| `[openaq]` | `api_host` | `"api.openaq.org"` | non-empty `str` | OpenAQ HTTPS hostname (without URL scheme). |
| `[openaq]` | `api_key_env_var` | `"OPENAQ_API_KEY"` | non-empty `str` | Env var checked before `api_key_file`. |
| `[openaq]` | `timeout_seconds` | `30.0` | finite `float > 0` | OpenAQ per-request HTTPS timeout in seconds. |
| `[openaq]` | `request_delay_seconds` | `4.0` | finite `float >= 0` | Delay in seconds between OpenAQ API calls. |
| `[openaq]` | `page_limit` | `1000` | `int > 0` | Maximum measurements requested per OpenAQ page. |
| `[openaq]` | `max_pages_per_sensor` | `500` | `int > 0` | Maximum pages fetched per sensor before advancing. |
| `[openaq]` | `days_per_month` | `30` | `int > 0` | Fixed day multiplier used by `--months`. |
| `[openaq]` | `days_per_year` | `365` | `int > 0` | Fixed day multiplier used by `--years`. |
| `[transform]` | `pollutants` | `["co", "no", "no2", "nox", "o3", "so2", "pm10", "pm25"]` | `list[str]` (non-empty items, lowercased) | Base pollutant filter; `[]` auto-discovers all `(pollutant, unit)` pairs. |
| `[transform]` | `round_decimals` | `4` | `int >= 0` | Decimal places for Stage 4 means (`0` writes integer strings). |
| `[transform]` | `csv_encoding` | `"utf-8-sig"` | valid Python codec | CSV text codec. `utf-8-sig` writes a BOM on headers (Excel/accent/`µg/m³` safety) and switches to `utf-8` on checkpoint appends. |
| `[weather]` | `api_host` | `"archive-api.open-meteo.com"` | non-empty `str` | Open-Meteo archive HTTPS hostname (without scheme). |
| `[weather]` | `api_path` | `"/v1/archive"` | non-empty `str` | Endpoint path (normalized with a leading `/`). |
| `[weather]` | `timezone` | `"GMT"` | non-empty `str` | Open-Meteo timezone parameter. **Must resolve to UTC/GMT** (`"GMT"` or `"UTC"`), as returned `YYYY-MM-DDTHH:MM` timestamps are parsed as UTC. |
| `[weather]` | `wind_speed_unit` | `"ms"` | `{"kmh", "ms", "mph", "kn"}` | Unit requested for `wind_speed_10m` in Open-Meteo responses. |
| `[weather]` | `hourly_variables` | 9 ERA5 vars | non-empty `list[str]` | Ordered Open-Meteo hourly variables appended in Stage 5 (`temperature_2m`, `relative_humidity_2m`, `wind_speed_10m`, `wind_direction_10m`, `surface_pressure`, `dew_point_2m`, `precipitation`, `shortwave_radiation`, `cloud_cover`). |
| `[weather]` | `chunk_days` | `365` | `int > 0` | Maximum inclusive days per Open-Meteo archive HTTP query. |
| `[weather]` | `request_delay_seconds` | `0.5` | finite `float >= 0` | Delay in seconds between Open-Meteo HTTP calls. |
| `[weather]` | `timeout_seconds` | `30.0` | finite `float > 0` | Open-Meteo per-request HTTPS timeout in seconds. |
| `[weather]` | `max_retries` | `3` | `int >= 0` | Retries on HTTP `429`, `5xx`, or transient network errors. |
| `[weather]` | `retry_backoff_seconds` | `2.0` | finite `float >= 0` | Base exponential backoff delay (`retry_backoff_seconds * 2**attempt`). |

## Pipeline Stages, Schemas & Behavior

| Stage | Output CSV | Exact Columns | Key Behavior |
| :--- | :--- | :--- | :--- |
| **1. `extract-list`** | `sensor_list.csv` | `station_id,station_name,station_longitude,station_latitude,sensor_id,sensor_pollutant,sensor_unit` | Queries `/v3/locations/{id}` once per station; extracts finite coordinates (`coordinates` or `bounds[0:2]`, else `""`); estimates Stage 2 runtime; checkpoints `station_idx` per station. |
| **2. `extract-values`** | `sensor_values.csv` | Stage 1 columns + `sensor_value,sensor_timestamp` | Paginates `/v3/sensors/{id}/measurements` up to `max_pages_per_sensor` with Stage 1–2 UTC bounds; formats `sensor_timestamp` as `YYYY-MM-DDTHH:MM:SS` (no `Z`); resumes from `(sensor_idx, page_idx)` without truncating or duplicating BOMs. |
| **3. `convert-wide`** | `sensor_values_wide.csv` | `station_id,station_name,station_longitude,station_latitude,sensor_id,<unit-tagged columns>,sensor_timestamp` | Pivots by `(station_id, station_name, station_longitude, station_latitude, sensor_id, sensor_timestamp)` (skips blank `sensor_pollutant`; last value wins on duplicate keys). See unit-slugging and ordering rules below. |
| **4. `collapse-wide`** | `sensor_values_collapsed.csv` | `station_id,station_name,station_longitude,station_latitude,sensor_timestamp,<unit-tagged columns>` | Floors UTC timestamps to `YYYY-MM-DDTHH:00:00`; groups by `(station_id, station_name, station_longitude, station_latitude, sensor_timestamp)`; averages each `<pollutant>_<unit>` column independently (ignoring blanks/`NaN`/`Inf`); sorts deterministically by `(station_id, sensor_timestamp, ...)`. |
| **5. `enrich-weather`** | `sensor_values_enriched.csv` | Stage 4 columns + configured `weather.hourly_variables` | Reads Stage 4 CSV read-only (rejecting header collisions with `hourly_variables`); groups lexicographically by `station_id`; validates first non-blank WGS84 `(lat, lon)` (`[-90, 90]`, `[-180, 180]`) and UTC `[min_date, max_date]`; fetches `chunk_days` spans with `429`/`5xx`/network retries; left-joins on `(station_id, floored_utc_hour)` and checkpoints `weather_station_idx` per station. |

### Unit-Slugging, Column Order, and Missing Data Rules

- **Unit-slugging (`make_pollutant_column`):** Converts `µ` (`U+00B5`) and `μ` (`U+03BC`) -> `u`, `²` -> `2`, `³` -> `3`, `%` -> `pct`; lowercases; replaces runs matching `[^a-z0-9]+` with `_` (stripping outer `_`); and falls back to `unknown` if either normalized pollutant or unit is empty (e.g., `o3` + `µg/m³` -> `o3_ug_m3`, `co` + `ppm` -> `co_ppm`, `co` + `""` -> `co_unknown`).
- **Deterministic column order (Stages 3–4):** When `transform.pollutants` is non-empty, columns are ordered by configured base-pollutant index and then alphabetically by full `<pollutant>_<unit>` name (so `co_ppb` precedes `co_ppm`, never merging units). When `transform.pollutants = []`, all `(pollutant, unit)` pairs are auto-discovered and ordered alphabetically.
- **Stage 5 missing/lagged cells:** Open-Meteo ERA5 archive lags ~5 days behind real time; `null`/missing hours, non-finite values, or stations with missing/invalid coordinates or timestamps yield empty strings `""` for meteorological columns.

### Checkpointing & Run Snapshots

- **`results/etl_checkpoint.json`:** Persisted atomically via sibling temp files (`fsync` + `Path.replace`) tracking `station_idx`, `sensor_idx`, `page_idx`, and `weather_station_idx`. Subsequent runs resume from the last completed boundary; corrupt checkpoint JSON logs a warning and resets to defaults.
- **`results/resolved_config.json`:** Written atomically at the end of each run without secrets or API keys. Records `stage`, `datetime_from`, `datetime_to`, `project_root`, `config_path`, all resolved TOML sections, and `weather_units` (observed Open-Meteo `hourly_units`, or `{}` when Stage 5 did not query stations).

## Testing

Run the offline unit and CLI test suite (uses `pythonpath = ["src"]` from `pyproject.toml`):

```powershell
python -m pytest -v
```
