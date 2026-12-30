import os
import tempfile
from pathlib import Path

# Config is read at import time, so point it at a scratch folder before anything loads.
os.environ["KT_DATA"] = tempfile.mkdtemp(prefix="kt_")
os.environ.pop("DBT_TARGET_PATH", None)

import pytest  # noqa: E402

from pipeline.config import DATA  # noqa: E402


@pytest.fixture(scope="session")
def data() -> Path:
    return DATA
