"""Reproducible OpenAQ air-quality and Open-Meteo ERA5 weather ETL package.

Pipeline stages configured via ``configs/general_config.toml``:
    1. ``extract-list``: Fetch station metadata and sensor catalogs to ``sensor_list.csv``.
    2. ``extract-values``: Fetch raw sensor measurements to ``sensor_values.csv``.
    3. ``convert-wide``: Pivot raw rows to unit-tagged columns in ``sensor_values_wide.csv``.
    4. ``collapse-wide``: Aggregate hourly UTC means per station in ``sensor_values_collapsed.csv``.
    5. ``enrich-weather``: Left-join ERA5 hourly meteorology to ``sensor_values_enriched.csv``.
"""

from __future__ import annotations

__all__ = ["__version__"]
__version__ = "0.2.0"
