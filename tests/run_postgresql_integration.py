"""Run the PostgreSQL integration suite with periodic hang diagnostics."""
from __future__ import annotations

import faulthandler
from pathlib import Path
import sys
import unittest

# Direct script execution places tests/ at sys.path[0]. Add the repository
# root for orchestrator.* and storage_contracts imports. Use tests/ as both
# unittest's start and top-level directory: this repository intentionally
# does not require tests/ to be a Python package with __init__.py.
REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
TESTS_DIRECTORY = REPOSITORY_ROOT / "tests"
sys.path.insert(0, str(REPOSITORY_ROOT))

faulthandler.enable()
faulthandler.dump_traceback_later(180, repeat=True)

try:
    suite = unittest.defaultTestLoader.discover(
        str(TESTS_DIRECTORY),
        pattern="test_postgresql_integration.py",
        top_level_dir=str(TESTS_DIRECTORY),
    )
    result = unittest.TextTestRunner(verbosity=2).run(suite)
finally:
    faulthandler.cancel_dump_traceback_later()

raise SystemExit(0 if result.wasSuccessful() else 1)
