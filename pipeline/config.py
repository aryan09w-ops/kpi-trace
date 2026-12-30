import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA = Path(os.environ.get("KT_DATA", ROOT / "data")).resolve()
WAREHOUSE = DATA / "warehouse.duckdb"
SERVE = DATA / "serve"
ADS_URL = os.environ.get("KT_ADS_URL", "http://127.0.0.1:8099")
# Demo key only. In production this comes from a secret manager.
PII_KEY = os.environ.get("KT_PII_KEY", "local-demo-key").encode()
