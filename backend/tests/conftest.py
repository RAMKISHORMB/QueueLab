"""Pytest configuration isolating test SQLite DB and FakeRedis before app imports."""

from __future__ import annotations

import atexit
import os
import shutil
import sys
import tempfile
from pathlib import Path

_TEST_TMP = Path(tempfile.mkdtemp(prefix="queuelab_pytest_"))
atexit.register(lambda: shutil.rmtree(_TEST_TMP, ignore_errors=True))

os.environ["DATABASE_URL"] = f"sqlite:///{(_TEST_TMP / 'queuelab_test.db').as_posix()}"
os.environ["QUEUELAB_ENV"] = "test"
os.environ["QUEUELAB_API_KEY"] = ""
os.environ.setdefault("DISABLE_SQLALCHEMY_CEXT", "1")

BACKEND_DIR = Path(__file__).resolve().parents[1]
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))
