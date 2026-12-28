"""Run the PostgreSQL integration suite with periodic hang diagnostics."""
from __future__ import annotations

import faulthandler
from pathlib import Path
import sys
import unittest


def main() -> int:
    # Direct script execution places tests/ at sys.path[0]. Add the repository
    # root for orchestrator.* and storage_contracts imports. Use tests/ as both
    # unittest's start and top-level directory: this repository intentionally
    # does not require tests/ to be a package with __init__.py.
    repository_root = Path(__file__).resolve().parents[1]
    tests_directory = repository_root / "tests"
    sys.path.insert(0, str(repository_root))

    faulthandler.enable()
    faulthandler.dump_traceback_later(180, repeat=True)
    try:
        suite = unittest.TestSuite()
        for pattern in (
            "test_postgresql_integration.py",
            "test_postgresql_parent_crash_slot_recovery.py",
            "test_postgresql_parent_owned_provider_invocation.py",
        ):
            suite.addTests(unittest.defaultTestLoader.discover(
                str(tests_directory),
                pattern=pattern,
                top_level_dir=str(tests_directory),
            ))
        result = unittest.TextTestRunner(verbosity=2).run(suite)
    finally:
        faulthandler.cancel_dump_traceback_later()

    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    # Multiprocessing uses the spawn start method in CI. Keep test discovery
    # behind this guard so spawned children can import __main__ safely instead
    # of recursively launching the integration suite during bootstrapping.
    raise SystemExit(main())
