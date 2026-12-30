"""Change data capture: read the store's change log from the last committed position.

The new watermark commits in the same transaction as the rows it covers, so a crash
either keeps both or neither. Rerunning can never skip or double-load a change.
"""
import hashlib
import hmac
import json
import sqlite3

import pandas as pd

from .config import DATA, PII_KEY
from .warehouse import append, get_watermark, set_watermark, transaction

CHUNK = 100_000
PII_FIELDS = ("name", "email", "phone")


def pseudonymise(payload: str) -> str:
    """Replace personal fields with keyed hashes before anything reaches the warehouse."""
    row = json.loads(payload)
    for field in PII_FIELDS:
        if row.get(field) is not None:
            digest = hmac.new(PII_KEY, str(row[field]).encode(), hashlib.sha256)
            row[field] = digest.hexdigest()[:24]
    return json.dumps(row)


def load(con, batch_id: int, chunk: int = CHUNK) -> int:
    source = sqlite3.connect(DATA / "shop.db")
    total = 0
    try:
        while True:
            position = int(get_watermark(con, "shop.change_log", "0"))
            df = pd.read_sql_query(
                "SELECT seq, table_name, op, pk, payload, committed_at FROM change_log "
                "WHERE seq > ? ORDER BY seq LIMIT ?", source, params=(position, chunk))
            if df.empty:
                return total
            people = df["table_name"] == "customers"
            df.loc[people, "payload"] = df.loc[people, "payload"].map(pseudonymise)
            df["committed_at"] = pd.to_datetime(df["committed_at"])
            with transaction(con):
                total += append(con, "raw.cdc_events", df, batch_id)
                set_watermark(con, "shop.change_log", df["seq"].max(), batch_id)
    finally:
        source.close()
