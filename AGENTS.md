# AGENTS.md — Scientific Python Engineering & Architecture Guidelines

This repository follows strict software engineering standards designed for **scientific reproducibility, clarity, and low-friction collaboration**. Any researcher or AI agent opening a file for the first time should be able to understand what it does, what inputs it expects, and how to run it without hunting through the rest of the codebase.

**Guiding Principle:** Prefer explicit, readable, boring code over clever abstractions.

---

## 1. Repository Layout & Separation of Concerns

Maintain a predictable top-level structure so code, configuration, data, and outputs never mix:

```text
project_root/
├── configs/        # All experiment, dataset, and environment definitions (.toml)
├── data/
│   ├── raw/        # Immutable source datasets (read-only; NEVER modified by code)
│   └── processed/  # Derived datasets generated strictly by reproducible scripts
├── outputs/        # Experiment artifacts, metrics, plots, and saved config snapshots
├── src/
│   └── <package>/  # Pure application, domain, and algorithm logic ONLY
├── tests/          # Automated unit and CLI tests mirroring src/<package>/
└── pyproject.toml  # Package metadata, dependencies, and project root anchor
```

- **Strict Boundary:** `src/` is reserved *exclusively* for logic, algorithms, and data processing. Never hardcode experiment hyperparameters, dataset paths, or environment-specific defaults inside source files.
- **Data Immutability:** Treat `data/raw/` as read-only. Every transformation must write to a separate output directory.

---

## 2. Configuration, Paths & Reproducibility

### TOML Configuration
- Store all external configuration (paths, hyperparameters, feature sets, seeds, model settings) in `.toml` files under `configs/`.
- Parse TOML with Python's built-in `tomllib` (Python 3.11+) and immediately hydrate values into a typed, immutable configuration dataclass.
- **No Hidden Defaults:** Required experiment parameters must be explicitly declared in the `.toml` file. Fail loudly if a required key is missing rather than silently falling back to an undocumented magic number.

### Dynamic Path Resolution
- **Strictly Forbidden:** Local absolute paths (e.g., `/home/user/...`, `C:\...`) and fragile relative paths that assume a specific current working directory (CWD).
- Always use `pathlib.Path`.
- Resolve the project root dynamically from a centralized helper (e.g., locating `pyproject.toml` via `Path(__file__).resolve().parents`) or at the CLI entry point, then anchor all relative paths read from `configs/` against that root.

### Scientific Determinism
- **Explicit Randomness:** Never rely on unseeded global RNG state. Accept an explicit `seed: int` from the configuration and pass local generators (e.g., `rng = np.random.default_rng(seed)`) into functions that sample or shuffle.
- **Traceable Runs:** When an experiment writes results to `outputs/`, save a copy of the exact resolved configuration alongside the artifacts so every result can be reproduced verbatim.

---

## 3. Clean Code, Typing & Researcher-Friendly Clarity

Write code assuming the next reader is a domain researcher who has never seen this project before.

- **Single-Responsibility Functions:** Keep functions small, cohesive, and focused on one well-defined task. Extract complex intermediate transformations into named helper functions that read like a step-by-step method section.
- **Intention-Revealing Names:** Use domain-accurate names (`normalized_flux`, `train_indices`, `forecast_horizon`) rather than cryptic abbreviations (`df2`, `tmp`, `x_proc`).
- **Strict Type Hints:**
  - Begin every module with `from __future__ import annotations`.
  - Annotate all function parameters, return types, and non-trivial attributes using modern syntax (`list[str]`, `Path | None`, `collections.abc.Sequence`).
- **Immutable Data Containers:** Use `@dataclass(frozen=True, slots=True)` for configurations, experiment parameters, dataset records, and result payloads to prevent accidental mutation and reduce memory overhead.
- **Self-Contained Docstrings:** Document public functions, classes, and modules using concise Google- or NumPy-style docstrings. For scientific routines, explicitly state **input/output array or table shapes, physical/statistical units, and key assumptions**.

---

## 4. Pragmatic Architecture & Simple Design Patterns

Apply SOLID principles pragmatically—never over-engineer simple research scripts into deep class hierarchies.

- **Single Responsibility (SRP):** Every module, class, and function must have one clear purpose and one reason to change. Separate *I/O*, *pure computation*, and *orchestration* so core algorithms can be tested without touching the filesystem.
- **Dependency Injection over Globals:** Pass configurations, resolved paths, random generators, and external dependencies explicitly as arguments. Avoid module-level mutable state or hidden singletons.
- **Composition over Inheritance:** Prefer small functions and `typing.Protocol` interfaces over deep inheritance trees.
- **Justified Design Patterns:** Introduce classic patterns *only* when real variation exists in the codebase:
  - **Strategy / Protocol:** Swapping interchangeable models, preprocessing steps, or evaluation metrics.
  - **Factory:** Instantiating datasets, models, or pipelines dynamically from a TOML config key.
  - **Builder:** Assembling multi-stage experiments or complex validated configs step by step.

---

## 5. CLI Design & Modular Execution

Every executable script must behave like a clean, inspectable command-line tool.

- **Module Execution:** Design all runnable scripts to execute as Python modules (`python -m <package>.<module> --config configs/exp.toml`). Never rely on mutating `sys.path`.
- **Standard Library `argparse`:** Define explicit flags, help strings, types (`type=Path`), and usage examples. Isolate parser construction in its own `build_parser() -> argparse.ArgumentParser` function.
- **Testable Entry Point:** Encapsulate execution in `main(argv: Sequence[str] | None = None) -> int` returning an explicit exit code (`0` for success). This allows unit tests to invoke `main(["--config", "..."])` directly without spawning subprocesses or patching `sys.argv`.

### Canonical Entry-Point Template

```python
from __future__ import annotations

import argparse
import logging
from collections.abc import Sequence
from pathlib import Path

logger = logging.getLogger(__name__)


def configure_logging(level: str) -> None:
    """Configure root logging once at the CLI boundary."""
    logging.basicConfig(
        level=getattr(logging, level.upper()),
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )


def build_parser() -> argparse.ArgumentParser:
    """Build and return the CLI argument parser."""
    parser = argparse.ArgumentParser(
        prog="python -m my_project.run_experiment",
        description="Run a reproducible experiment defined by a TOML config.",
    )
    parser.add_argument(
        "--config",
        type=Path,
        required=True,
        help="Path to the experiment TOML configuration file.",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
        help="Logging verbosity (default: INFO).",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entry point. Returns process exit code."""
    parser = build_parser()
    args = parser.parse_args(argv)
    configure_logging(args.log_level)

    try:
        logger.info("Loading configuration from %s", args.config)
        # 1. Resolve project root and load/validate typed config
        # 2. Run pure, injected domain logic
        # 3. Persist artifacts and config snapshot
    except (OSError, ValueError) as exc:
        logger.error("Execution aborted: %s", exc)
        raise SystemExit(f"error: {exc}") from exc

    logger.info("Completed successfully.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
```

---

## 6. Defensive Programming, Error Handling & Logging

- **Fail Fast:** Validate config keys, file existence, data schemas, and value bounds immediately on startup—before launching expensive computations.
- **Clean Error Boundaries:**
  - Catch expected operational errors (`OSError`, `ValueError`, `KeyError` from malformed configs) at the top-level `main()` boundary and terminate cleanly with an actionable message (`raise SystemExit(f"error: {exc}") from exc`).
  - Let unexpected programming bugs surface with full tracebacks (or log them via `logger.exception(...)`) so real defects are never silently masked.
- **Structured `logging` vs. `print`:**
  - In library modules under `src/`, obtain a module-scoped logger (`logger = logging.getLogger(__name__)`) and **never** configure handlers or `basicConfig` at import time.
  - Use lazy `%`-formatting in log calls (`logger.info("Loaded %d rows from %s", n_rows, path)`) rather than eager f-strings.
  - Reserve `print()` strictly for intentional, direct CLI stdout output (e.g., listing available experiments or emitting machine-readable results). Never use `print()` for debugging or progress tracing.

---

## 7. Testing & Verification Checklist

Before considering any change complete, verify the following:

1. **Pure Logic Tested in Isolation:** Core mathematical/algorithmic functions have unit tests using small synthetic inputs (no dependence on large external datasets).
2. **CLI Tested Programmatically:** Entry points are tested by calling `main([...])` with temporary paths (`tmp_path` in `pytest`).
3. **Determinism Verified:** Running the same stochastic routine twice with the same seed produces identical results.
4. **Zero Hardcoded State:** No local absolute paths, no magic hyperparameters in `src/`, and no stray `print()` statements.
5. **Cold-Reader Check:** Every public function has type hints and a concise docstring stating its contract, inputs, and assumptions.