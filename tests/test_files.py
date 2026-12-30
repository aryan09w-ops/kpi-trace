import pandas as pd
import pytest

from pipeline import files
from pipeline.warehouse import connect

HEADER = "awb,order_id,courier,event,event_at,freight\n"
GOOD = "A1,1,SwiftShip,delivered,2026-06-05T10:00:00,60.5\n"


def frame(text):
    from io import StringIO
    return pd.read_csv(StringIO(text), dtype="string", keep_default_na=False)


@pytest.fixture
def con(tmp_path, monkeypatch):
    monkeypatch.setattr("pipeline.warehouse.WAREHOUSE", tmp_path / "w.duckdb")
    with connect() as c:
        yield c


def test_bad_rows_are_quarantined_with_reason_and_line():
    text = HEADER + GOOD + ",2,X,delivered,2026-06-05,1\nA3,3,X,teleported,32/13/2026,-4\n"
    clean, bad, _ = files.validate(frame(text), files.CONTRACTS["shipments"])
    assert clean["awb"].tolist() == ["A1"]
    assert bad["line_no"].tolist() == [3, 4]
    assert bad["reason"].tolist() == [
        "awb is empty", "event is invalid; event_at is invalid; freight is invalid"]


def test_renamed_column_is_absorbed_and_reported():
    text = HEADER.replace("freight", "freight_charge").strip() + ",zone\n" + GOOD.strip() + ",Z1\n"
    clean, bad, drift = files.validate(frame(text), files.CONTRACTS["shipments"])
    assert clean["freight"].tolist() == [60.5] and bad.empty
    assert drift == [("freight_charge", "renamed"), ("zone", "unexpected")]


def test_same_file_loads_once_and_revision_loads_as_new_version(con, tmp_path):
    f = tmp_path / "shipments_X_20260605.csv"
    f.write_text(HEADER + GOOD)
    assert files.load(con, 1, tmp_path) == 1
    assert files.load(con, 2, tmp_path) == 0
    f.write_text(HEADER + GOOD.replace("60.5", "70"))
    assert files.load(con, 3, tmp_path) == 1
    assert con.execute("SELECT version, status FROM ops.file_manifest ORDER BY 1").fetchall() == [
        (1, "loaded"), (2, "loaded")]


@pytest.mark.parametrize("body", [
    "awb,order_id\nA1,1\n",                                   # required columns missing
    HEADER + ",1,X,delivered,2026-06-05,1\n" * 30,            # too many bad rows
    "",                                                        # empty file
])
def test_untrustworthy_file_is_rejected_without_blocking_others(con, tmp_path, body):
    (tmp_path / "shipments_A.csv").write_text(body)
    (tmp_path / "shipments_B.csv").write_text(HEADER + GOOD)
    assert files.load(con, 1, tmp_path) == 1
    status = dict(con.execute("SELECT file_name, status FROM ops.file_manifest").fetchall())
    assert status == {"shipments_A.csv": "rejected", "shipments_B.csv": "loaded"}
