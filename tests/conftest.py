"""
Keeps every test away from the real ~/DIT_Projects.

The job journal (slate.db) is pointed at a temporary folder for the whole
run, so tests that drive the JobManager never write into the user's journal.
"""
import os
import shutil
import sys
import tempfile

os.environ.setdefault('QT_QPA_PLATFORM', 'offscreen')
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import pytest  # noqa: E402

import db  # noqa: E402

_JOURNAL_DIR = tempfile.mkdtemp(prefix="slate_test_journal_")
db.close()
db.DB_PATH = os.path.join(_JOURNAL_DIR, "slate.db")


@pytest.fixture(scope="session", autouse=True)
def _temporary_journal():
    yield
    db.close()
    shutil.rmtree(_JOURNAL_DIR, ignore_errors=True)
