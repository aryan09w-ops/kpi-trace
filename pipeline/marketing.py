"""Marketing API: resilient client, plus a lookback window to pick up restated spend."""
import random
import time
from datetime import date, timedelta

import pandas as pd
import requests

from .config import ADS_URL
from .warehouse import append, get_watermark, set_watermark, transaction

LOOKBACK_DAYS = 7  # the platform restates for 3 days; the margin is deliberate
ENDPOINTS = {"ad_spend": "raw.ad_spend", "sessions": "raw.sessions"}


def get_json(url: str, params: dict, attempts: int = 7, base_delay: float = 0.1) -> dict:
    """GET with exponential backoff and jitter. Honours Retry-After. 4xx other than 429 is fatal."""
    for attempt in range(1, attempts + 1):
        delay = base_delay * 2 ** (attempt - 1) * random.uniform(0.5, 1.5)
        try:
            r = requests.get(url, params=params, timeout=10)
            if r.status_code < 400:
                return r.json()
            if r.status_code != 429 and r.status_code < 500:
                r.raise_for_status()
            error = f"HTTP {r.status_code}"
            delay = max(delay, float(r.headers.get("Retry-After", 0)))
        except (requests.ConnectionError, requests.Timeout) as err:
            error = type(err).__name__
        if attempt < attempts:
            time.sleep(delay)
    raise RuntimeError(f"{url} failed after {attempts} attempts, last error: {error}")


def load(con, batch_id: int, base_url: str | None = None) -> int:
    total = 0
    for endpoint, table in ENDPOINTS.items():
        source = f"marketing.{endpoint}"
        latest = date.fromisoformat(get_watermark(con, source, "2000-01-01"))
        params = {"date_from": str(latest - timedelta(days=LOOKBACK_DAYS)), "page": 1}
        rows = []
        while params["page"]:
            body = get_json(f"{base_url or ADS_URL}/v1/{endpoint}", params)
            rows += body["data"]
            params["page"] = body["next_page"]
        if not rows:
            continue
        df = pd.DataFrame(rows)
        df["date"] = pd.to_datetime(df["date"])
        with transaction(con):
            total += append(con, table, df, batch_id)
            set_watermark(con, source, df["date"].max().date(), batch_id)
    return total
