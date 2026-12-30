"""Dagster view of the pipeline: assets, lineage, dbt tests as asset checks, daily schedule.

    dagster dev -m pipeline.definitions      (needs `python -m sim api` running)
"""
import os
import sys
from pathlib import Path

from dagster import (
    AssetExecutionContext,
    AssetKey,
    AssetSelection,
    AssetSpec,
    Backoff,
    Definitions,
    MaterializeResult,
    RetryPolicy,
    ScheduleDefinition,
    asset,
    define_asset_job,
    in_process_executor,
    multi_asset,
)
from dagster_dbt import DbtCliResource, dbt_assets

from . import cdc, files, marketing
from .config import ROOT
from .publish import publish
from .run import dbt_env, run_dbt
from .warehouse import connect, finish_batch, start_batch

for key, value in dbt_env().items():
    os.environ.setdefault(key, value)
MANIFEST = Path(os.environ["DBT_TARGET_PATH"]) / "manifest.json"
if not MANIFEST.exists():
    run_dbt("parse", "--quiet")

RETRY = RetryPolicy(max_retries=2, delay=30, backoff=Backoff.EXPONENTIAL)


def _load(loader) -> int:
    with connect() as con:
        batch_id = start_batch(con)
        try:
            rows = loader(con, batch_id)
        except Exception as err:
            finish_batch(con, batch_id, "failed", note=str(err)[:500])
            raise
        finish_batch(con, batch_id, "loaded", rows)
        return rows


@asset(key=["raw", "cdc_events"], group_name="ingest", retry_policy=RETRY)
def cdc_events() -> MaterializeResult:
    """Row-level changes from the store database."""
    return MaterializeResult(metadata={"rows": _load(cdc.load)})


@multi_asset(specs=[AssetSpec(["raw", "shipment_events"], group_name="ingest"),
                    AssetSpec(["raw", "settlements"], group_name="ingest")], retry_policy=RETRY)
def partner_files():
    """Courier and payment gateway CSV drops."""
    rows = _load(files.load)
    for name in ("shipment_events", "settlements"):
        yield MaterializeResult(asset_key=AssetKey(["raw", name]), metadata={"rows_both_feeds": rows})


@multi_asset(specs=[AssetSpec(["raw", "ad_spend"], group_name="ingest"),
                    AssetSpec(["raw", "sessions"], group_name="ingest")], retry_policy=RETRY)
def marketing_api():
    """Ad spend and sessions."""
    rows = _load(marketing.load)
    for name in ("ad_spend", "sessions"):
        yield MaterializeResult(asset_key=AssetKey(["raw", name]), metadata={"rows_both_feeds": rows})


@dbt_assets(manifest=MANIFEST)
def warehouse_models(context: AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()


@asset(deps=[warehouse_models], group_name="serve")
def published_marts() -> MaterializeResult:
    """Tested marts, swapped in atomically for the dashboard."""
    return MaterializeResult(metadata={"path": str(publish())})


daily = define_asset_job("daily_refresh", selection=AssetSelection.all())
defs = Definitions(
    assets=[cdc_events, partner_files, marketing_api, warehouse_models, published_marts],
    jobs=[daily],
    schedules=[ScheduleDefinition(job=daily, cron_schedule="0 6 * * *",
                                  execution_timezone="Asia/Kolkata")],
    resources={"dbt": DbtCliResource(
        project_dir=str(ROOT / "dbt"), profiles_dir=str(ROOT / "dbt"),
        dbt_executable=str(Path(sys.executable).parent / "dbt"))},
    executor=in_process_executor,  # DuckDB allows one writer at a time
)
