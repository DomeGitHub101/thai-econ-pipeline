"""Shared paths, constants, and retry policies for thai-econ-pipeline orchestration."""

from __future__ import annotations

import os
import shutil
import sys
from pathlib import Path

from dagster import Backoff, Jitter, RetryPolicy

PACKAGE_DIR = Path(__file__).resolve().parent
ORCHESTRATION_DIR = PACKAGE_DIR.parent


def _detect_repo_root() -> Path:
    """Locate the repository root for both editable and wheel/site-packages installs."""
    env_root = os.environ.get("THAI_ECON_REPO_ROOT")
    if env_root:
        return Path(env_root).resolve()

    candidate = ORCHESTRATION_DIR.parent
    if (candidate / "dbt").is_dir() or (candidate / "CONTRACTS.md").is_file():
        return candidate

    cwd = Path.cwd().resolve()
    if (cwd / "dbt").is_dir() or (cwd / "CONTRACTS.md").is_file():
        return cwd

    return candidate


REPO_ROOT = _detect_repo_root()

DBT_PROJECT_DIR = Path(os.environ.get("DBT_PROJECT_DIR", str(REPO_ROOT / "dbt"))).resolve()
DBT_PROFILES_DIR = Path(os.environ.get("DBT_PROFILES_DIR", str(DBT_PROJECT_DIR))).resolve()
FALLBACK_MANIFEST_PATH = PACKAGE_DIR / "fallback_manifest.json"
FALLBACK_DBT_PROJECT_DIR = PACKAGE_DIR / "fallback_dbt_project"

SCHEDULE_CRON = "0 8 * * *"
SCHEDULE_TIMEZONE = "Asia/Bangkok"

DEFAULT_RETRY_POLICY = RetryPolicy(
    max_retries=3,
    delay=30,
    backoff=Backoff.EXPONENTIAL,
    jitter=Jitter.PLUS_MINUS,
)


def get_dbt_project_dir() -> Path:
    """Return the dbt project directory, falling back to the bundled stub if unmerged."""
    if (DBT_PROJECT_DIR / "dbt_project.yml").is_file():
        return DBT_PROJECT_DIR
    return FALLBACK_DBT_PROJECT_DIR


def get_dbt_profiles_dir() -> Path:
    """Return the dbt profiles directory, falling back to the bundled stub if unmerged."""
    if (DBT_PROFILES_DIR / "profiles.yml").is_file():
        return DBT_PROFILES_DIR
    return FALLBACK_DBT_PROJECT_DIR


def get_dbt_executable() -> str:
    """Locate the dbt CLI executable on PATH or alongside the active Python interpreter."""
    on_path = shutil.which("dbt")
    if on_path:
        return on_path

    exe_name = "dbt.exe" if sys.platform == "win32" else "dbt"
    sibling = Path(sys.executable).resolve().parent / exe_name
    if sibling.is_file():
        return str(sibling)

    return "dbt"


def get_dbt_manifest_path() -> Path:
    """Resolve the dbt manifest.json path.

    Priority:
    1. Explicit ``DBT_MANIFEST_PATH`` environment variable (if file exists).
    2. Compiled project manifest at ``<DBT_PROJECT_DIR>/target/manifest.json``.
    3. Bundled fallback manifest so unit tests and definition validation succeed
       even before ``dbt parse`` has been executed.
    """
    explicit = os.environ.get("DBT_MANIFEST_PATH")
    if explicit:
        explicit_path = Path(explicit).resolve()
        if explicit_path.is_file():
            return explicit_path

    compiled_manifest = DBT_PROJECT_DIR / "target" / "manifest.json"
    if compiled_manifest.is_file():
        return compiled_manifest

    return FALLBACK_MANIFEST_PATH
