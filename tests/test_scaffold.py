"""Tests for project scaffolding, packaging metadata, and TOML config."""

from __future__ import annotations

import tomllib
from pathlib import Path

from conftest import write_test_project

import air_data

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_pipeline_toml_has_all_required_sections() -> None:
    """Verify configs/pipeline.toml defines all required sections and defaults."""
    with open(REPO_ROOT / "configs" / "pipeline.toml", "rb") as f:
        data = tomllib.load(f)

    assert set(data.keys()) == {"paths", "openaq", "transform", "weather"}
    assert data["paths"]["output_dir"] == "results"
    assert data["paths"]["api_key_file"] == "configs/openaq-key.txt"
    assert data["paths"]["stations_file"] == "configs/stations.txt"
    assert len(data["weather"]["hourly_variables"]) == 9


def test_package_metadata_and_zero_runtime_dependencies() -> None:
    """Verify pyproject.toml declares zero runtime dependencies and air_data exports version."""
    with open(REPO_ROOT / "pyproject.toml", "rb") as f:
        pyproject = tomllib.load(f)

    assert pyproject["project"]["name"] == "air-data"
    assert pyproject["project"]["dependencies"] == []
    assert pyproject["project"]["scripts"]["air-data"] == "air_data.cli:main"
    assert air_data.__all__ == ["__version__"]
    assert air_data.__version__ == "0.2.0"


def test_gitignore_excludes_secrets_and_results() -> None:
    """Verify .gitignore ignores API key file and generated outputs."""
    gitignore_lines = {
        line.strip()
        for line in (REPO_ROOT / ".gitignore").read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.strip().startswith("#")
    }
    assert "configs/openaq-key.txt" in gitignore_lines
    assert "results/" in gitignore_lines


def test_write_test_project_creates_isolated_layout(tmp_path: Path) -> None:
    """Verify tests/conftest.py helper produces a valid project layout with overrides."""
    project_root, config_path = write_test_project(
        tmp_path,
        overrides={"openaq": {"page_limit": 50}, "transform": {"pollutants": []}},
    )
    assert project_root == tmp_path
    assert (project_root / "pyproject.toml").is_file()
    assert (project_root / "configs" / "openaq-key.txt").is_file()
    assert (project_root / "configs" / "stations.txt").is_file()
    with open(config_path, "rb") as f:
        parsed = tomllib.load(f)
    assert parsed["openaq"]["page_limit"] == 50
    assert parsed["transform"]["pollutants"] == []
