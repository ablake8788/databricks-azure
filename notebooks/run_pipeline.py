# notebooks/run_pipeline.py

# databricks_azure/
# ├─ notebooks/                         # Databricks-facing orchestration
# │  └─ run_pipeline.py                 # Driver to launch pipeline (params, environment)
# │
# ├─ resources/                         # Databricks Asset Bundle / deployment descriptors
# │  └─ bundle.yml                      # Jobs/tasks/cluster definitions
# │
# ├─ src/                               # Installable Python package source
# │  └─ schwab_etl/                     # Core ETL library (medallion pattern)
# │     ├─ __init__.py                  # Package init
# │     ├─ __main__.py                  # CLI/module entrypoint (python -m schwab_etl)
# │     ├─ main.py                      # Pipeline coordinator / dispatcher
# │     ├─ config.py                    # Env/config management
# │     ├─ jdbc.py                      # External DB connectivity helpers
# │     ├─ bronze_ingest.py             # Bronze stage ingestion
# │     ├─ silver_transform.py          # Silver stage transformations
# │     └─ gold_aggregates.py           # Gold stage aggregates/curation
# │
# ├─ pyproject.toml                     # Packaging + tooling config
# ├─ requirements-dev.txt               # Dev dependencies
# ├─ project_info.docx                  # Documentation
# ├─ required_packages.docx             # Documentation
# └─ .venv/                             # Local virtual environment (local only)



from __future__ import annotations

import os
import sys
import json
import logging
import subprocess
from dataclasses import dataclass
from typing import Optional, Dict, Any, List

from pyspark.python.pyspark.shell import spark


# -----------------------------
# Logging
# -----------------------------
def _configure_logging(level: str = "INFO") -> None:
    lvl = getattr(logging, level.upper(), logging.INFO)
    logging.basicConfig(
        level=lvl,
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
    )


logger = logging.getLogger("run_pipeline")


# -----------------------------
# Databricks helpers
# -----------------------------
def _in_databricks() -> bool:
    # Conservative check: dbutils present and spark context usually exists.
    return "dbutils" in globals() or "DATABRICKS_RUNTIME_VERSION" in os.environ


def _get_dbutils():
    # If running in a notebook, `dbutils` is usually in globals().
    if "dbutils" in globals():
        return globals()["dbutils"]
    return None


def _ensure_widgets() -> None:
    """
    Create widgets only if they do not already exist.
    In Databricks, trying to re-create an existing widget throws.
    """
    dbutils = _get_dbutils()
    if not dbutils:
        return

    existing = {w.name for w in dbutils.widgets.get()}  # type: ignore[attr-defined]

    def _text(name: str, default: str, label: str) -> None:
        if name not in existing:
            dbutils.widgets.text(name, default, label)  # type: ignore[attr-defined]

    def _dropdown(name: str, default: str, choices: List[str], label: str) -> None:
        if name not in existing:
            dbutils.widgets.dropdown(name, default, choices, label)  # type: ignore[attr-defined]

    _dropdown("env", "dev", ["dev", "test", "prod"], "Environment")
    _dropdown("stages", "all", ["all", "bronze", "silver", "gold"], "Stages to run")
    _text("run_id", "", "Run ID (optional)")
    _text("start_date", "", "Start date (YYYY-MM-DD, optional)")
    _text("end_date", "", "End date (YYYY-MM-DD, optional)")
    _dropdown("full_refresh", "false", ["false", "true"], "Full refresh")
    _dropdown("dry_run", "false", ["false", "true"], "Dry run")
    _dropdown("log_level", "INFO", ["DEBUG", "INFO", "WARNING", "ERROR"], "Log level")
    _text("extra_json", "{}", "Extra params as JSON (optional)")


def _get_widget(name: str, default: str = "") -> str:
    dbutils = _get_dbutils()
    if not dbutils:
        return default
    try:
        return dbutils.widgets.get(name)  # type: ignore[attr-defined]
    except Exception:
        return default


# -----------------------------
# Inputs
# -----------------------------
@dataclass(frozen=True)
class RunParams:
    env: str = "dev"
    stages: str = "all"            # all|bronze|silver|gold
    run_id: str = ""
    start_date: str = ""           # YYYY-MM-DD or empty
    end_date: str = ""             # YYYY-MM-DD or empty
    full_refresh: bool = False
    dry_run: bool = False
    log_level: str = "INFO"
    extra: Dict[str, Any] = None   # misc user-defined params


def _parse_bool(s: str) -> bool:
    return str(s).strip().lower() in {"1", "true", "t", "yes", "y"}


def _load_params_from_databricks() -> RunParams:
    _ensure_widgets()

    extra_raw = _get_widget("extra_json", "{}").strip() or "{}"
    try:
        extra = json.loads(extra_raw)
        if not isinstance(extra, dict):
            raise ValueError("extra_json must be a JSON object.")
    except Exception as e:
        raise ValueError(f"Invalid extra_json: {e}")

    return RunParams(
        env=_get_widget("env", "dev"),
        stages=_get_widget("stages", "all"),
        run_id=_get_widget("run_id", ""),
        start_date=_get_widget("start_date", ""),
        end_date=_get_widget("end_date", ""),
        full_refresh=_parse_bool(_get_widget("full_refresh", "false")),
        dry_run=_parse_bool(_get_widget("dry_run", "false")),
        log_level=_get_widget("log_level", "INFO"),
        extra=extra,
    )


def _load_params_from_cli(argv: Optional[List[str]] = None) -> RunParams:
    import argparse

    p = argparse.ArgumentParser(description="Run Schwab ETL pipeline")
    p.add_argument("--env", default="dev", choices=["dev", "test", "prod"])
    p.add_argument("--stages", default="all", choices=["all", "bronze", "silver", "gold"])
    p.add_argument("--run-id", default="")
    p.add_argument("--start-date", default="", help="YYYY-MM-DD (optional)")
    p.add_argument("--end-date", default="", help="YYYY-MM-DD (optional)")
    p.add_argument("--full-refresh", action="store_true")
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--log-level", default="INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"])
    p.add_argument("--extra-json", default="{}", help="Extra params as JSON object")
    ns = p.parse_args(argv)

    try:
        extra = json.loads(ns.extra_json)
        if not isinstance(extra, dict):
            raise ValueError("extra-json must be a JSON object.")
    except Exception as e:
        raise ValueError(f"Invalid --extra-json: {e}")

    return RunParams(
        env=ns.env,
        stages=ns.stages,
        run_id=ns.run_id,
        start_date=ns.start_date,
        end_date=ns.end_date,
        full_refresh=bool(ns.full_refresh),
        dry_run=bool(ns.dry_run),
        log_level=ns.log_level,
        extra=extra,
    )


# -----------------------------
# Execution / Dispatch
# -----------------------------
def _as_dict(p: RunParams) -> Dict[str, Any]:
    return {
        "env": p.env,
        "stages": p.stages,
        "run_id": p.run_id,
        "start_date": p.start_date,
        "end_date": p.end_date,
        "full_refresh": p.full_refresh,
        "dry_run": p.dry_run,
        "log_level": p.log_level,
        "extra": p.extra or {},
    }


def _call_python_module(params: RunParams) -> int:
    """
    Fallback: run `python -m schwab_etl ...` if direct imports fail.
    Adjust flags to match what your __main__.py supports.
    """
    cmd = [
        sys.executable, "-m", "schwab_etl",
        "--env", params.env,
        "--stages", params.stages,
    ]
    if params.run_id:
        cmd += ["--run-id", params.run_id]
    if params.start_date:
        cmd += ["--start-date", params.start_date]
    if params.end_date:
        cmd += ["--end-date", params.end_date]
    if params.full_refresh:
        cmd += ["--full-refresh"]
    if params.dry_run:
        cmd += ["--dry-run"]
    cmd += ["--log-level", params.log_level]
    cmd += ["--extra-json", json.dumps(params.extra or {})]

    logger.info("Fallback execution: %s", " ".join(cmd))
    return subprocess.call(cmd)


def run(params: RunParams) -> None:
    _configure_logging(params.log_level)

    logger.info("Starting pipeline with params: %s", json.dumps(_as_dict(params), default=str))

    # Primary path: import and call library entrypoint
    try:
        import schwab_etl.main as etl_main  # type: ignore

        if hasattr(etl_main, "run_pipeline"):
            logger.info("Dispatching to schwab_etl.main.run_pipeline(...)")

            etl_main.run_pipeline(
                spark=spark,  # <-- required
                env=params.env,
                stages=params.stages,
                run_id=params.run_id,
                start_date=params.start_date or None,
                end_date=params.end_date or None,
                full_refresh=params.full_refresh,
                dry_run=params.dry_run,
                **(params.extra or {}),
            )

            # etl_main.run_pipeline(
            #     env=params.env,
            #     stages=params.stages,
            #     run_id=params.run_id,
            #     start_date=params.start_date or None,
            #     end_date=params.end_date or None,
            #     full_refresh=params.full_refresh,
            #     dry_run=params.dry_run,
            #     **(params.extra or {}),
            # )
            logger.info("Pipeline completed successfully.")
            return

        if hasattr(etl_main, "main"):
            logger.info("Dispatching to schwab_etl.main.main(...)")
            # Many teams implement main(argv=None). If yours differs, adjust here.
            etl_main.main(_as_dict(params))  # type: ignore[arg-type]
            logger.info("Pipeline completed successfully.")
            return

        raise AttributeError("No run_pipeline(...) or main(...) found in schwab_etl.main")

    except Exception as e:
        logger.warning("Direct dispatch failed: %s", e, exc_info=True)

    # Secondary path: fallback to module execution
    rc = _call_python_module(params)
    if rc != 0:
        raise RuntimeError(f"Pipeline failed (fallback exit code {rc}).")


# -----------------------------
# Entrypoint
# -----------------------------
if __name__ == "__main__":
    if _in_databricks():
        params = _load_params_from_databricks()
    else:
        params = _load_params_from_cli()

    run(params)
