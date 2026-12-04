"""Dagster asset checks wrapping Soda Core quality checks."""

import importlib
import subprocess
import sys

from dagster import (
    AssetCheckExecutionContext,
    AssetCheckResult,
    AssetKey,
    MetadataValue,
    asset_check,
)

from thai_econ_orchestration.constants import DEFAULT_RETRY_POLICY, REPO_ROOT


def _invoke_quality_checks() -> tuple[bool, str, str]:
    """Run Soda Core quality checks via Python API, falling back to subprocess CLI."""
    repo_root_str = str(REPO_ROOT)
    if repo_root_str not in sys.path:
        sys.path.insert(0, repo_root_str)

    try:
        quality_module = importlib.import_module("quality.run")
        run_checks = getattr(quality_module, "run_checks", None)
        if callable(run_checks):
            passed = bool(run_checks())
            return passed, "python_api", ""
    except ModuleNotFoundError:
        pass

    completed = subprocess.run(
        [sys.executable, "-m", "quality.run"],
        cwd=repo_root_str,
        check=False,
        capture_output=True,
        text=True,
    )
    output = (completed.stdout or "") + (completed.stderr or "")
    return completed.returncode == 0, "subprocess", output.strip()


@asset_check(
    asset=AssetKey(["marts", "fct_fx_monthly"]),
    name="soda_fx_quality_checks",
    blocking=True,
    retry_policy=DEFAULT_RETRY_POLICY,
    description=(
        "Runs Soda Core data quality checks from quality/ against raw.fx_rates "
        "and marts.fct_fx_monthly."
    ),
)
def soda_fx_quality_checks(context: AssetCheckExecutionContext) -> AssetCheckResult:
    """Execute Soda Core checks after the FX marts have been built."""
    context.log.info("Running Soda Core data quality checks via quality.run")
    passed, execution_mode, output = _invoke_quality_checks()

    metadata = {
        "execution_mode": MetadataValue.text(execution_mode),
        "checked_tables": MetadataValue.text("raw.fx_rates, marts.fct_fx_monthly"),
    }
    if output:
        metadata["output_tail"] = MetadataValue.text(output[-2000:])

    if passed:
        context.log.info("Soda Core quality checks passed (%s)", execution_mode)
    else:
        context.log.error("Soda Core quality checks failed (%s)", execution_mode)

    return AssetCheckResult(passed=passed, metadata=metadata)
