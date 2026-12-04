"""Dagster Definitions, jobs, schedules, and resources for thai-econ-pipeline."""

from __future__ import annotations

from dagster import AssetSelection, Definitions, ScheduleDefinition, define_asset_job
from dagster_dbt import DbtCliResource

from thai_econ_orchestration.assets import raw_fx_rates, thai_econ_dbt_assets
from thai_econ_orchestration.checks import soda_fx_quality_checks
from thai_econ_orchestration.constants import (
    SCHEDULE_CRON,
    SCHEDULE_TIMEZONE,
    get_dbt_executable,
    get_dbt_profiles_dir,
    get_dbt_project_dir,
)

daily_fx_pipeline = define_asset_job(
    name="daily_fx_pipeline",
    selection=AssetSelection.all(),
    description=(
        "Full daily ELT pipeline: ingest raw.fx_rates, build dbt staging/marts models "
        "(dim_currency, stg_fx_rates, fct_fx_daily, fct_fx_monthly), and run Soda quality checks."
    ),
)

daily_fx_schedule = ScheduleDefinition(
    name="daily_fx_schedule",
    job=daily_fx_pipeline,
    cron_schedule=SCHEDULE_CRON,
    execution_timezone=SCHEDULE_TIMEZONE,
    description="Runs daily_fx_pipeline every day at 08:00 Asia/Bangkok.",
)

dbt_resource = DbtCliResource(
    project_dir=str(get_dbt_project_dir()),
    profiles_dir=str(get_dbt_profiles_dir()),
    dbt_executable=get_dbt_executable(),
)

defs = Definitions(
    assets=[raw_fx_rates, thai_econ_dbt_assets],
    asset_checks=[soda_fx_quality_checks],
    jobs=[daily_fx_pipeline],
    schedules=[daily_fx_schedule],
    resources={"dbt": dbt_resource},
)
