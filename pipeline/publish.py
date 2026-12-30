"""Write-audit-publish: dashboards only ever see data that passed every dbt test.

Each batch gets its own folder. Readers follow a LATEST pointer that is swapped atomically,
so a dashboard never sees half a publish and never locks the warehouse.
"""
import os
import shutil
from pathlib import Path

from .config import DATA, SERVE
from .warehouse import connect

TABLES = {
    "kpi_daily": "marts.kpi_daily", "kpi_weekly_total": "marts.kpi_weekly_total",
    "kpi_weekly_segment": "marts.kpi_weekly_segment", "kpi_drivers": "marts.kpi_drivers",
    "kpi_alerts": "marts.kpi_alerts", "recon_settlements": "marts.recon_settlements",
    "cohort_retention": "marts.cohort_retention",
    "batches": "ops.batches", "file_manifest": "ops.file_manifest",
    "quarantine": "ops.quarantine", "schema_drift": "ops.schema_drift",
}
BI_TABLES = ["core.fct_orders", "core.fct_order_items", "core.dim_products", "core.dim_customers",
             "core.dim_dates", "marts.kpi_daily", "marts.kpi_drivers", "marts.recon_settlements"]
KEEP = 3


def _copy(con, table: str, target: Path):
    con.execute(f"COPY (SELECT * FROM {table}) TO '{target.as_posix()}' (FORMAT parquet)")


def publish() -> Path:
    SERVE.mkdir(parents=True, exist_ok=True)
    with connect(read_only=True) as con:
        batch = con.execute("SELECT max(batch_id) FROM ops.batches").fetchone()[0]
        target = SERVE / f"v{batch:06d}"
        shutil.rmtree(target, ignore_errors=True)
        target.mkdir()
        for name, table in TABLES.items():
            _copy(con, table, target / f"{name}.parquet")
    pointer = SERVE / "LATEST.tmp"
    pointer.write_text(target.name)
    os.replace(pointer, SERVE / "LATEST")
    for old in sorted(SERVE.glob("v*"))[:-KEEP]:
        shutil.rmtree(old, ignore_errors=True)
    return target


def export_bi() -> Path:
    """Fixed-path star schema for Power BI or Tableau."""
    target = DATA / "bi"
    target.mkdir(parents=True, exist_ok=True)
    with connect(read_only=True) as con:
        for table in BI_TABLES:
            _copy(con, table, target / f"{table.split('.')[1]}.parquet")
    return target
