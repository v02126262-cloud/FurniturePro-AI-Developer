"""Run the PostgreSQL integration suite with periodic hang diagnostics."""
from __future__ import annotations

import faulthandler
from pathlib import Path
import sys
import unittest

# Executing this file directly puts tests/ at sys.path[0], not the repository
# root. The integration module imports orchestrator.* and storage_contracts,
# so make the repository root explicit for every invocation.
REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPOSITORY_ROOT))

faulthandler.enable()
faulthandler.dump_traceback_later(180, repeat=True)

try:
    suite = unittest.defaultTestLoader.discover(
        str(REPOSITORY_ROOT / "tests"),
        pattern="test_postgresql_integration.py",
        top_level_dir=str(REPOSITORY_ROOT),
    )
    result = unittest.TextTestRunner(verbosity=2).run(suite)
finally:
    faulthandler.cancel_dump_traceback_later()

raise SystemExit(0 if result.wasSuccessful() else 1)
