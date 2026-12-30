"""One pipeline run: extract and load, transform and test with dbt, then publish."""
import os
import subprocess
import sys

from . import cdc, files, marketing
from .config import DATA, ROOT, WAREHOUSE
from .publish import publish
from .warehouse import connect, finish_batch, start_batch


def dbt_env() -> dict:
    return {**os.environ, "KT_WAREHOUSE": str(WAREHOUSE),
            "DBT_TARGET_PATH": os.environ.get("DBT_TARGET_PATH", str(DATA / "dbt")),
            "DBT_LOG_PATH": str(DATA / "dbt"), "DBT_SEND_ANONYMOUS_USAGE_STATS": "false"}


def run_dbt(*args: str):
    dbt_dir = str(ROOT / "dbt")
    command = [sys.executable, "-c", "from dbt.cli.main import cli; cli()", *args,
               "--project-dir", dbt_dir, "--profiles-dir", dbt_dir]
    subprocess.run(command, env=dbt_env(), check=True)


def extract_load(ads_url: str | None = None) -> dict:
    with connect() as con:
        batch_id = start_batch(con)
        try:
            counts = {"cdc": cdc.load(con, batch_id), "files": files.load(con, batch_id),
                      "marketing": marketing.load(con, batch_id, ads_url)}
        except Exception as err:
            finish_batch(con, batch_id, "failed", note=str(err)[:500])
            raise
        rejected = con.execute("SELECT count(*) FROM ops.file_manifest WHERE status = 'rejected' "
                               "AND _batch_id = ?", [batch_id]).fetchone()[0]
        finish_batch(con, batch_id, "loaded", sum(counts.values()),
                     f"{rejected} files rejected" if rejected else None)
    return {"batch_id": batch_id, **counts}


def run(ads_url: str | None = None, full_refresh: bool = False):
    summary = extract_load(ads_url)
    print("loaded", summary, flush=True)
    status, note = "failed", "dbt build failed, nothing published"
    try:
        run_dbt("build", "--quiet", *(["--full-refresh"] if full_refresh else []))
        status, note = "published", None
    finally:
        with connect() as con:
            con.execute("UPDATE ops.batches SET status = ?, note = coalesce(?, note), "
                        "finished_at = now()::TIMESTAMP WHERE batch_id = ?",
                        [status, note, summary["batch_id"]])
    print("published", publish(), flush=True)
    return summary
