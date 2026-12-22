"""Run the PostgreSQL integration suite with periodic hang diagnostics."""
from __future__ import annotations

import faulthandler
import unittest

faulthandler.enable()
faulthandler.dump_traceback_later(180, repeat=True)

try:
    suite = unittest.defaultTestLoader.discover(
        "tests", pattern="test_postgresql_integration.py",
    )
    result = unittest.TextTestRunner(verbosity=2).run(suite)
finally:
    faulthandler.cancel_dump_traceback_later()

raise SystemExit(0 if result.wasSuccessful() else 1)
