"""CLI and Python entrypoint for running Soda Core data quality checks."""

from __future__ import annotations

import argparse
import os
import re
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

QUALITY_DIR = Path(__file__).resolve().parent
DEFAULT_CONFIG_PATH = QUALITY_DIR / "configuration.yml"
CHECKS_DIR = QUALITY_DIR / "checks"

REQUIRED_ENV_VARS: tuple[str, ...] = (
    "POSTGRES_HOST",
    "POSTGRES_PORT",
    "POSTGRES_DB",
    "POSTGRES_USER",
    "POSTGRES_PASSWORD",
)


@dataclass(frozen=True)
class CheckSuite:
    """Mapping of a logical check suite to its Soda data source and SodaCL file."""

    name: str
    data_source: str
    checks_file: Path


DEFAULT_SUITES: tuple[CheckSuite, ...] = (
    CheckSuite(
        name="raw",
        data_source="thai_econ_raw",
        checks_file=CHECKS_DIR / "raw_fx_checks.yml",
    ),
    CheckSuite(
        name="marts",
        data_source="thai_econ_marts",
        checks_file=CHECKS_DIR / "marts_fx_checks.yml",
    ),
)

_ENV_VAR_PATTERN = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")


def validate_env(env: Mapping[str, str] | None = None) -> list[str]:
    """Return a list of missing required POSTGRES_* environment variables."""
    source = os.environ if env is None else env
    return [var for var in REQUIRED_ENV_VARS if not source.get(var)]


def render_configuration(
    config_path: Path = DEFAULT_CONFIG_PATH,
    env: Mapping[str, str] | None = None,
) -> str:
    """Render `configuration.yml` by substituting `${VAR}` placeholders from env."""
    source = os.environ if env is None else env
    raw_text = config_path.read_text(encoding="utf-8")

    def _replace(match: re.Match[str]) -> str:
        var_name = match.group(1)
        if var_name not in source or not source[var_name]:
            raise KeyError(f"Missing required environment variable: {var_name}")
        return source[var_name]

    return _ENV_VAR_PATTERN.sub(_replace, raw_text)


def _default_scan_factory() -> Any:
    """Import and instantiate `soda.scan.Scan` lazily."""
    from soda.scan import Scan

    return Scan()


def _print_suite_summary(suite: CheckSuite, scan: Any, exit_code: int) -> None:
    """Print a human-readable summary for a single Soda scan."""
    print(f"\n=== Soda Quality Suite: {suite.name} ({suite.data_source}) ===")
    results = scan.get_scan_results() if hasattr(scan, "get_scan_results") else {}
    checks = results.get("checks", []) if isinstance(results, dict) else []

    if checks:
        for check in checks:
            outcome = str(check.get("outcome", "unknown")).upper()
            table = check.get("table", "")
            name = check.get("name", check.get("definition", "<unnamed check>"))
            prefix = f"{table}: " if table else ""
            print(f"  [{outcome}] {prefix}{name}")
    else:
        print(f"  (scan exit_code={exit_code})")

    if scan.has_error_logs():
        error_text = scan.get_error_logs_text()
        if error_text:
            print("  Errors:")
            for line in error_text.splitlines():
                print(f"    {line}")


def run_checks(
    *,
    suites: Sequence[CheckSuite] | None = None,
    config_path: Path = DEFAULT_CONFIG_PATH,
    scan_factory: Callable[[], Any] | None = None,
    load_env_file: bool = True,
) -> bool:
    """Execute Soda Core data quality checks against Postgres.

    Args:
        suites: Optional sequence of `CheckSuite` definitions to execute.
            Defaults to both `raw` and `marts` suites.
        config_path: Path to Soda `configuration.yml`.
        scan_factory: Optional callable returning a Soda `Scan` instance (useful for tests).
        load_env_file: When True, load `.env` via `python-dotenv` without overriding
            existing environment variables.

    Returns:
        True when every suite finishes with exit code 0, zero check failures, and
        zero error logs; False otherwise.
    """
    if load_env_file:
        load_dotenv(override=False)

    missing = validate_env()
    if missing:
        print(
            f"ERROR: Missing required environment variables: {', '.join(missing)}",
            file=sys.stderr,
        )
        return False

    if not config_path.is_file():
        print(f"ERROR: Soda configuration file not found: {config_path}", file=sys.stderr)
        return False

    target_suites = DEFAULT_SUITES if suites is None else tuple(suites)
    factory = _default_scan_factory if scan_factory is None else scan_factory

    all_passed = True
    for suite in target_suites:
        if not suite.checks_file.is_file():
            print(f"ERROR: SodaCL checks file not found: {suite.checks_file}", file=sys.stderr)
            all_passed = False
            continue

        scan = factory()
        scan.set_scan_definition_name(f"thai_econ_{suite.name}")
        scan.set_data_source_name(suite.data_source)
        scan.add_configuration_yaml_file(str(config_path))
        scan.add_sodacl_yaml_file(str(suite.checks_file))

        exit_code = scan.execute()
        _print_suite_summary(suite, scan, exit_code)

        suite_passed = (
            exit_code == 0 and not scan.has_check_fails() and not scan.has_error_logs()
        )
        if not suite_passed:
            all_passed = False

    status = "PASSED" if all_passed else "FAILED"
    print(f"\nData quality checks {status}.")
    return all_passed


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m quality.run",
        description="Run Soda Core data quality checks for thai-econ-pipeline.",
    )
    parser.add_argument(
        "--suite",
        choices=("all", "raw", "marts"),
        default="all",
        help="Which check suite to run (default: all).",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint returning 0 on success and 1 on any failure or error."""
    args = _parse_args(argv)
    if args.suite == "all":
        selected_suites = DEFAULT_SUITES
    else:
        selected_suites = tuple(s for s in DEFAULT_SUITES if s.name == args.suite)

    return 0 if run_checks(suites=selected_suites) else 1


if __name__ == "__main__":
    sys.exit(main())
