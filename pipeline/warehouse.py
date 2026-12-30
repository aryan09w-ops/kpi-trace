"""Warehouse connection, raw/ops tables, and batch bookkeeping."""
from contextlib import contextmanager

import duckdb

from .config import WAREHOUSE

DDL = """
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS ops;
CREATE SEQUENCE IF NOT EXISTS ops.batch_seq;
CREATE TABLE IF NOT EXISTS ops.batches (
    batch_id BIGINT PRIMARY KEY, started_at TIMESTAMP, finished_at TIMESTAMP,
    status VARCHAR, rows_loaded BIGINT, note VARCHAR);
CREATE TABLE IF NOT EXISTS ops.watermarks (source VARCHAR PRIMARY KEY, value VARCHAR, _batch_id BIGINT);
CREATE TABLE IF NOT EXISTS ops.file_manifest (
    file_name VARCHAR, version INTEGER, sha256 VARCHAR, feed VARCHAR, status VARCHAR,
    rows_ok BIGINT, rows_bad BIGINT, note VARCHAR, _batch_id BIGINT,
    PRIMARY KEY (file_name, version));
CREATE TABLE IF NOT EXISTS ops.quarantine (
    feed VARCHAR, file_name VARCHAR, line_no BIGINT, reason VARCHAR, payload JSON, _batch_id BIGINT);
CREATE TABLE IF NOT EXISTS ops.schema_drift (
    feed VARCHAR, file_name VARCHAR, column_name VARCHAR, kind VARCHAR, _batch_id BIGINT);
CREATE TABLE IF NOT EXISTS raw.cdc_events (
    seq BIGINT, table_name VARCHAR, op VARCHAR, pk BIGINT, payload JSON,
    committed_at TIMESTAMP, _batch_id BIGINT);
CREATE TABLE IF NOT EXISTS raw.shipment_events (
    awb VARCHAR, order_id BIGINT, courier VARCHAR, event VARCHAR, event_at TIMESTAMP,
    freight DOUBLE, _file_name VARCHAR, _batch_id BIGINT);
CREATE TABLE IF NOT EXISTS raw.settlements (
    payout_id VARCHAR, order_id BIGINT, kind VARCHAR, amount DOUBLE, fee DOUBLE,
    settled_on DATE, _file_name VARCHAR, _batch_id BIGINT);
CREATE TABLE IF NOT EXISTS raw.ad_spend (
    date DATE, channel VARCHAR, spend DOUBLE, _batch_id BIGINT);
CREATE TABLE IF NOT EXISTS raw.sessions (
    date DATE, channel VARCHAR, sessions BIGINT, _batch_id BIGINT);
"""


@contextmanager
def connect(read_only: bool = False):
    con = duckdb.connect(str(WAREHOUSE), read_only=read_only)
    try:
        con.execute("SET memory_limit = '2GB'")
        if not read_only:
            con.execute(DDL)
        yield con
    finally:
        con.close()


@contextmanager
def transaction(con):
    con.execute("BEGIN")
    try:
        yield
        con.execute("COMMIT")
    except BaseException:
        con.execute("ROLLBACK")
        raise


def append(con, table: str, frame, batch_id: int) -> int:
    """Append a DataFrame, matching columns by name."""
    if len(frame):
        frame = frame.assign(_batch_id=batch_id)
        con.register("_incoming", frame)
        con.execute(f"INSERT INTO {table} BY NAME SELECT * FROM _incoming")
        con.unregister("_incoming")
    return len(frame)


def get_watermark(con, source: str, default: str) -> str:
    row = con.execute("SELECT value FROM ops.watermarks WHERE source = ?", [source]).fetchone()
    return row[0] if row else default


def set_watermark(con, source: str, value, batch_id: int):
    con.execute("INSERT OR REPLACE INTO ops.watermarks VALUES (?, ?, ?)",
                [source, str(value), batch_id])


def start_batch(con) -> int:
    batch_id = con.execute("SELECT nextval('ops.batch_seq')").fetchone()[0]
    con.execute("INSERT INTO ops.batches VALUES (?, now()::TIMESTAMP, NULL, 'running', 0, NULL)",
                [batch_id])
    return batch_id


def finish_batch(con, batch_id: int, status: str, rows: int = 0, note: str | None = None):
    con.execute("UPDATE ops.batches SET finished_at = now()::TIMESTAMP, status = ?, "
                "rows_loaded = ?, note = ? WHERE batch_id = ?", [status, rows, note, batch_id])
