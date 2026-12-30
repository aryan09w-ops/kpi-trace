"""Change capture on its own: exactly-once loading and pseudonymisation."""
from datetime import date

import pytest

from pipeline import cdc
from pipeline.warehouse import connect
from sim.shop import Shop


@pytest.fixture
def shop(tmp_path, monkeypatch):
    monkeypatch.setattr("pipeline.warehouse.WAREHOUSE", tmp_path / "w.duckdb")
    monkeypatch.setattr(cdc, "DATA", tmp_path)
    shop = Shop(tmp_path)
    shop.run_until(date(2026, 6, 5))
    yield shop
    shop.close()


def test_crash_mid_load_neither_loses_nor_repeats_changes(shop, monkeypatch):
    real, calls = cdc.set_watermark, []

    def crash_on_second(*args):
        calls.append(1)
        if len(calls) == 2:
            raise OSError("power cut")
        real(*args)
    with connect() as con:
        monkeypatch.setattr(cdc, "set_watermark", crash_on_second)
        with pytest.raises(OSError):
            cdc.load(con, 1, chunk=1_000)
        assert con.execute("SELECT count(*) FROM raw.cdc_events").fetchone() == (1_000,)
        monkeypatch.setattr(cdc, "set_watermark", real)
        cdc.load(con, 2, chunk=1_000)
        got = con.execute("SELECT count(*), count(DISTINCT seq), max(seq) FROM raw.cdc_events")
        expected = shop.db.execute("SELECT count(*) FROM change_log").fetchone()[0]
        assert expected > 2_000 and got.fetchone() == (expected,) * 3


def test_no_personal_data_reaches_the_warehouse(shop):
    leak = "payload::VARCHAR LIKE '%@example.com%' OR payload::VARCHAR LIKE '%+9190%'"
    with connect() as con:
        cdc.load(con, 1)
        people, leaked = con.execute(
            f"SELECT count(*), count(*) FILTER (WHERE {leak}) FROM raw.cdc_events "
            "WHERE table_name = 'customers'").fetchone()
    assert people > 0 and leaked == 0
