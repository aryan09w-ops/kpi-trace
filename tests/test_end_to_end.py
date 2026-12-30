"""The guarantees that matter, exercised on a small real run of the whole pipeline."""
from datetime import date

import pytest
from streamlit.testing.v1 import AppTest

from pipeline import run
from pipeline.config import ROOT, SERVE
from pipeline.warehouse import connect
from sim import world
from sim.api import serve
from sim.shop import Shop

FACTS = ["core.fct_orders", "core.fct_order_items", "core.dim_products", "marts.kpi_daily",
         "marts.recon_settlements"]


def fingerprint():
    with connect(read_only=True) as con:
        return {t: con.execute(f"SELECT count(*), bit_xor(hash(x)) FROM {t} x").fetchone()
                for t in FACTS}


def query(sql):
    with connect(read_only=True) as con:
        return con.execute(sql).fetchall()


@pytest.fixture(scope="module")
def shop(data):
    """Bootstrap to 18 June, then two incremental runs that cross late and re-sent files."""
    shop = Shop(data)
    for day in (18, 22, 25):
        shop.run_until(date(2026, 6, day))
        with serve(data) as url:
            run.run(url)
    yield shop
    shop.close()


def test_incremental_equals_full_rebuild(shop, data):
    incremental = fingerprint()
    run.run_dbt("run", "--quiet", "--full-refresh")
    assert fingerprint() == incremental


def test_rerun_without_new_data_changes_nothing(shop, data):
    before = fingerprint()
    with serve(data) as url:
        summary = run.run(url)
    assert summary["cdc"] == summary["files"] == 0
    assert fingerprint() == before


def test_restated_ad_spend_replaces_the_first_estimate(shop):
    rows = dict(query("SELECT date, ad_spend FROM marts.kpi_daily WHERE channel = 'meta'"))
    day, as_of = date(2026, 6, 21), date(2026, 6, 25)
    assert rows[day] == pytest.approx(world.spend(day, "meta", as_of))
    assert rows[day] > world.spend(day, "meta", date(2026, 6, 22))
    versions = query("SELECT count(DISTINCT spend) FROM raw.ad_spend "
                     "WHERE channel = 'meta' AND date = '2026-06-21'")
    assert versions[0][0] > 1  # history of what we were told is kept


def test_erasure_requests_propagate(shop):
    assert query("SELECT count(*) FROM core.dim_customers WHERE is_erased")[0][0] > 0


def test_dashboard_renders_every_tab(shop):
    app = AppTest.from_file(str(ROOT / "app" / "dashboard.py"), default_timeout=60).run()
    assert not app.exception
    # The headline must equal the warehouse, not merely render.
    shown = {m.label: m.value for m in app.metric}
    missing = query("SELECT count(*) FROM marts.recon_settlements "
                    "WHERE recon_status IN ('missing', 'short_paid')")[0][0]
    assert shown["Orders underpaid"] == f"{missing:,}"
    app.selectbox[1].select("Meta").run()
    assert not app.exception


def test_failed_transform_leaves_the_published_version_alone(shop, data, monkeypatch):
    live = (SERVE / "LATEST").read_text()

    def broken(*args):
        raise RuntimeError("a dbt test failed")
    monkeypatch.setattr(run, "run_dbt", broken)
    with serve(data) as url, pytest.raises(RuntimeError):
        run.run(url)
    assert (SERVE / "LATEST").read_text() == live
    assert query("SELECT status FROM ops.batches ORDER BY batch_id DESC LIMIT 1") == [("failed",)]
