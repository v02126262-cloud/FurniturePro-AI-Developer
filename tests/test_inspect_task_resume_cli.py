import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from orchestrator.inspect_task_resume import main


class InspectTaskResumeCliTests(unittest.TestCase):
    def test_requires_explicit_database_paths(self):
        with self.assertRaises(SystemExit) as caught:
            main([])
        self.assertEqual(caught.exception.code, 2)

    def test_reports_read_only_failure_for_missing_databases(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            output = io.StringIO()
            with contextlib.redirect_stdout(output):
                code = main([
                    "--queue-db", str(root / "queue.sqlite"),
                    "--run-db", str(root / "runs.sqlite"),
                    "--provider-db", str(root / "provider.sqlite"),
                ])
            self.assertEqual(code, 2)
            report = json.loads(output.getvalue())
            self.assertFalse(report["ok"])
            self.assertTrue(report["read_only"])
            self.assertFalse(report["automatic_resume"])
            self.assertFalse(report["automatic_provider_retry"])

    def test_prints_json_report_and_returns_success(self):
        report = {
            "ok": True, "read_only": True, "automatic_resume": False,
            "automatic_provider_retry": False, "items": [],
        }
        output = io.StringIO()
        with patch("orchestrator.inspect_task_resume.inspect_task_resume_state", return_value=report):
            with contextlib.redirect_stdout(output):
                code = main([
                    "--queue-db", "queue.sqlite", "--run-db", "runs.sqlite",
                    "--provider-db", "provider.sqlite",
                ])
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(output.getvalue()), report)


if __name__ == "__main__":
    unittest.main()
