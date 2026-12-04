"""Dagster assets for the Thai Economic Indicators (FX) ELT pipeline."""

import importlib
import os
import subprocess
import sys
from collections.abc import Mapping
from typing import Any

from dagster import AssetExecutionContext, AssetKey, MaterializeResult, MetadataValue, asset
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, dbt_assets

from thai_econ_orchestration.constants import (
    DEFAULT_RETRY_POLICY,
    REPO_ROOT,
    get_dbt_manifest_path,
)


class ThaiEconDbtTranslator(DagsterDbtTranslator):
    """Maps dbt resources to Dagster asset keys and groups.

    Links the dbt source ``raw.fx_rates`` directly to the Dagster ``raw_fx_rates``
    asset so the full ELT lineage is connected in the Dagster asset graph.
    """

    def get_asset_key(self, dbt_resource_props: Mapping[str, Any]) -> AssetKey:
        if (
            dbt_resource_props.get("resource_type") == "source"
            and dbt_resource_props.get("source_name") == "raw"
            and dbt_resource_props.get("name") == "fx_rates"
        ):
            return AssetKey(["raw_fx_rates"])
        return super().get_asset_key(dbt_resource_props)

    def get_group_name(self, dbt_resource_props: Mapping[str, Any]) -> str | None:
        schema = dbt_resource_props.get("schema")
        if schema in {"staging", "marts"}:
            return f"dbt_{schema}"
        return "dbt"


def _invoke_ingest() -> tuple[int | None, str]:
    """Run the FX ingest step via Python API, falling back to subprocess CLI."""
    repo_root_str = str(REPO_ROOT)
    if repo_root_str not in sys.path:
        sys.path.insert(0, repo_root_str)

    try:
        ingest_module = importlib.import_module("ingest.run")
        run_ingest = getattr(ingest_module, "run_ingest", None)
        if callable(run_ingest):
            result = run_ingest()
            rows = int(result) if isinstance(result, int) else None
            return rows, "python_api"
    except ModuleNotFoundError:
        pass

    completed = subprocess.run(
        [sys.executable, "-m", "ingest.run"],
        cwd=repo_root_str,
        check=True,
        capture_output=True,
        text=True,
    )
    _ = completed.stdout
    return None, "subprocess"


@asset(
    group_name="ingest",
    retry_policy=DEFAULT_RETRY_POLICY,
    description=(
        "Ingests daily FX rates against THB into raw.fx_rates via ingest.run "
        "(Frankfurter API, Bank of Thailand API, or local fixture)."
    ),
)
def raw_fx_rates(context: AssetExecutionContext) -> MaterializeResult:
    """Materialize raw.fx_rates by running the ingest module."""
    ingest_source = os.environ.get("INGEST_SOURCE", "frankfurter")
    context.log.info("Starting FX rate ingestion (INGEST_SOURCE=%s)", ingest_source)

    rows_upserted, execution_mode = _invoke_ingest()

    metadata: dict[str, Any] = {
        "ingest_source": MetadataValue.text(ingest_source),
        "execution_mode": MetadataValue.text(execution_mode),
        "target_table": MetadataValue.text("raw.fx_rates"),
    }
    if rows_upserted is not None:
        metadata["rows_upserted"] = MetadataValue.int(rows_upserted)

    context.log.info(
        "Completed FX rate ingestion via %s (rows_upserted=%s)",
        execution_mode,
        rows_upserted,
    )
    return MaterializeResult(metadata=metadata)


@dbt_assets(
    manifest=get_dbt_manifest_path(),
    dagster_dbt_translator=ThaiEconDbtTranslator(),
    retry_policy=DEFAULT_RETRY_POLICY,
)
def thai_econ_dbt_assets(context: AssetExecutionContext, dbt: DbtCliResource):
    """Build all dbt seeds, staging views, mart tables, and dbt tests for thai_econ."""
    yield from dbt.cli(["build"], context=context).stream()
