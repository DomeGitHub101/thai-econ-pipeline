"""Unit tests for thai_econ_orchestration Dagster definitions, jobs, schedules, and configs."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import patch

import yaml
from dagster import (
    AssetKey,
    Definitions,
    build_asset_check_context,
    build_asset_context,
)

from thai_econ_orchestration import daily_fx_pipeline, daily_fx_schedule, defs
from thai_econ_orchestration.assets import raw_fx_rates, thai_econ_dbt_assets
from thai_econ_orchestration.checks import soda_fx_quality_checks
from thai_econ_orchestration.constants import (
    DEFAULT_RETRY_POLICY,
    SCHEDULE_CRON,
    SCHEDULE_TIMEZONE,
    get_dbt_manifest_path,
)

ORCHESTRATION_ROOT = Path(__file__).resolve().parents[1]


def test_definitions_load_cleanly() -> None:
    """Definitions object validates cleanly without a live DB or compiled dbt manifest."""
    Definitions.validate_loadable(defs)


def test_asset_graph_and_lineage() -> None:
    """All contract assets exist and raw_fx_rates connects into dbt stg_fx_rates."""
    asset_graph = defs.resolve_asset_graph()
    all_keys = asset_graph.get_all_asset_keys()

    expected_keys = {
        AssetKey(["raw_fx_rates"]),
        AssetKey(["marts", "dim_currency"]),
        AssetKey(["staging", "stg_fx_rates"]),
        AssetKey(["marts", "fct_fx_daily"]),
        AssetKey(["marts", "fct_fx_monthly"]),
    }
    assert expected_keys == all_keys

    stg_parents = asset_graph.get(AssetKey(["staging", "stg_fx_rates"])).parent_keys
    assert AssetKey(["raw_fx_rates"]) in stg_parents

    daily_parents = asset_graph.get(AssetKey(["marts", "fct_fx_daily"])).parent_keys
    assert AssetKey(["staging", "stg_fx_rates"]) in daily_parents
    assert AssetKey(["marts", "dim_currency"]) in daily_parents

    monthly_parents = asset_graph.get(AssetKey(["marts", "fct_fx_monthly"])).parent_keys
    assert AssetKey(["marts", "fct_fx_daily"]) in monthly_parents


def test_daily_fx_pipeline_job_exists() -> None:
    """Job daily_fx_pipeline is registered and selects the full ELT graph and checks."""
    job_def = defs.resolve_job_def("daily_fx_pipeline")
    assert job_def.name == "daily_fx_pipeline"
    assert daily_fx_pipeline.name == "daily_fx_pipeline"

    asset_layer = job_def.asset_layer
    assert AssetKey(["raw_fx_rates"]) in asset_layer.executable_asset_keys
    assert AssetKey(["marts", "fct_fx_monthly"]) in asset_layer.executable_asset_keys
    assert any(
        spec.name == "soda_fx_quality_checks"
        and spec.asset_key == AssetKey(["marts", "fct_fx_monthly"])
        for spec in asset_layer.asset_graph.asset_check_keys
    )


def test_daily_fx_schedule_config() -> None:
    """Schedule runs daily_fx_pipeline at 08:00 Asia/Bangkok."""
    schedule = defs.resolve_schedule_def("daily_fx_schedule")
    assert schedule.name == daily_fx_schedule.name
    assert schedule.job_name == "daily_fx_pipeline"
    assert schedule.cron_schedule == SCHEDULE_CRON == "0 8 * * *"
    assert schedule.execution_timezone == SCHEDULE_TIMEZONE == "Asia/Bangkok"


def test_retry_policy_attached() -> None:
    """RetryPolicy is attached to ingest, dbt, and Soda asset check ops."""
    assert raw_fx_rates.op.retry_policy == DEFAULT_RETRY_POLICY
    assert thai_econ_dbt_assets.op.retry_policy == DEFAULT_RETRY_POLICY
    assert soda_fx_quality_checks.node_def.retry_policy == DEFAULT_RETRY_POLICY
    assert DEFAULT_RETRY_POLICY.max_retries >= 1


def test_raw_fx_rates_asset_execution_mocked() -> None:
    """raw_fx_rates calls ingest and attaches expected metadata."""
    with patch(
        "thai_econ_orchestration.assets._invoke_ingest",
        return_value=(300, "python_api"),
    ):
        context = build_asset_context()
        result = raw_fx_rates(context)

    assert result.metadata["rows_upserted"].value == 300
    assert result.metadata["execution_mode"].value == "python_api"
    assert result.metadata["target_table"].value == "raw.fx_rates"


def test_soda_asset_check_pass_and_fail_mocked() -> None:
    """soda_fx_quality_checks reflects pass/fail result from quality.run."""
    with patch(
        "thai_econ_orchestration.checks._invoke_quality_checks",
        return_value=(True, "python_api", ""),
    ):
        passed_result = soda_fx_quality_checks(build_asset_check_context())
    assert passed_result.passed is True

    with patch(
        "thai_econ_orchestration.checks._invoke_quality_checks",
        return_value=(False, "subprocess", "1 check failed"),
    ):
        failed_result = soda_fx_quality_checks(build_asset_check_context())
    assert failed_result.passed is False
    assert "1 check failed" in failed_result.metadata["output_tail"].value


def test_manifest_resolution_uses_fallback_when_absent(monkeypatch, tmp_path: Path) -> None:
    """get_dbt_manifest_path falls back cleanly when dbt/target/manifest.json is absent."""
    monkeypatch.delenv("DBT_MANIFEST_PATH", raising=False)
    monkeypatch.setattr("thai_econ_orchestration.constants.DBT_PROJECT_DIR", tmp_path)
    manifest_path = get_dbt_manifest_path()
    assert manifest_path.is_file()
    assert manifest_path.name == "fallback_manifest.json"


def test_dagster_and_workspace_yaml_valid() -> None:
    """dagster.yaml and workspace.yaml parse cleanly and match Postgres/module contracts."""
    dagster_cfg = yaml.safe_load((ORCHESTRATION_ROOT / "dagster.yaml").read_text(encoding="utf-8"))
    for section, expected_class in [
        ("run_storage", "PostgresRunStorage"),
        ("event_log_storage", "PostgresEventLogStorage"),
        ("schedule_storage", "PostgresScheduleStorage"),
    ]:
        assert dagster_cfg[section]["class"] == expected_class
        pg = dagster_cfg[section]["config"]["postgres_db"]
        assert pg["hostname"] == {"env": "POSTGRES_HOST"}
        assert pg["port"] == {"env": "POSTGRES_PORT"}
        assert pg["db_name"] == {"env": "POSTGRES_DB"}
        assert pg["username"] == {"env": "POSTGRES_USER"}
        assert pg["password"] == {"env": "POSTGRES_PASSWORD"}

    workspace_cfg = yaml.safe_load(
        (ORCHESTRATION_ROOT / "workspace.yaml").read_text(encoding="utf-8")
    )
    assert workspace_cfg["load_from"] == [{"python_module": "thai_econ_orchestration"}]
