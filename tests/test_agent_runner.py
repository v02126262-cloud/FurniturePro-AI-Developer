import json
import os
import sys
import unittest
import urllib.error
from unittest.mock import MagicMock, patch

from src.agent_runner import (
    DEFAULT_MODEL,
    MAX_TASK_CHARS,
    ROLES,
    call_groq,
    main,
    run_pipeline,
)


class AgentRunnerTests(unittest.TestCase):
    def test_default_model_and_three_implemented_roles(self):
        self.assertEqual(DEFAULT_MODEL, "openai/gpt-oss-120b")
        self.assertEqual(
            [role["name"] for role in ROLES],
            ["technical_lead", "specialist_engineer", "independent_reviewer"],
        )
        self.assertEqual(MAX_TASK_CHARS, 12_000)

    @patch("src.agent_runner.urllib.request.urlopen")
    def test_call_groq_sends_expected_request_and_returns_content(self, urlopen):
        response = MagicMock()
        response.__enter__.return_value.read.return_value = json.dumps({
            "choices": [{"message": {"content": "  proposal  "}}]
        }).encode()
        urlopen.return_value = response

        result = call_groq("test-secret", DEFAULT_MODEL, "system", "task")

        self.assertEqual(result, "proposal")
        request = urlopen.call_args.args[0]
        self.assertEqual(request.full_url, "https://api.groq.com/openai/v1/chat/completions")
        self.assertEqual(request.get_header("Authorization"), "Bearer test-secret")
        payload = json.loads(request.data.decode())
        self.assertEqual(payload["model"], DEFAULT_MODEL)
        self.assertEqual(payload["max_completion_tokens"], 1800)
        self.assertEqual(payload["messages"][1]["content"], "task")
        urlopen.assert_called_once_with(request, timeout=90)

    @patch("src.agent_runner.urllib.request.urlopen")
    def test_call_groq_converts_http_error_without_leaking_headers(self, urlopen):
        error = urllib.error.HTTPError(
            "https://api.groq.com", 429, "rate limited", {}, None
        )
        error.read = lambda: b'{"error":"quota"}'
        urlopen.side_effect = error

        with self.assertRaisesRegex(RuntimeError, "HTTP 429") as raised:
            call_groq("never-print-this-secret", DEFAULT_MODEL, "system", "task")
        self.assertNotIn("never-print-this-secret", str(raised.exception))

    @patch("src.agent_runner.urllib.request.urlopen")
    def test_call_groq_converts_network_error(self, urlopen):
        urlopen.side_effect = urllib.error.URLError("offline")
        with self.assertRaisesRegex(RuntimeError, "Network error"):
            call_groq("secret", DEFAULT_MODEL, "system", "task")

    @patch("src.agent_runner.urllib.request.urlopen")
    def test_call_groq_rejects_unexpected_response(self, urlopen):
        response = MagicMock()
        response.__enter__.return_value.read.return_value = b'{"unexpected": true}'
        urlopen.return_value = response
        with self.assertRaisesRegex(RuntimeError, "unexpected response format"):
            call_groq("secret", DEFAULT_MODEL, "system", "task")

    @patch("src.agent_runner.call_groq")
    def test_pipeline_runs_roles_in_order_and_passes_prior_context(self, call):
        call.side_effect = ["plan", "implementation proposal", "BLOCKED"]
        report = run_pipeline("bounded task", "secret", DEFAULT_MODEL)

        self.assertEqual(
            [stage["role"] for stage in report["stages"]],
            ["technical_lead", "specialist_engineer", "independent_reviewer"],
        )
        self.assertEqual(call.call_count, 3)
        self.assertIn("plan", call.call_args_list[1].args[3])
        self.assertIn("implementation proposal", call.call_args_list[2].args[3])
        self.assertFalse(report["repository_access"])
        self.assertFalse(report["repository_writes"])
        self.assertEqual(report["mode"], "read-only-proposal")

    @patch.dict(os.environ, {}, clear=True)
    @patch.object(sys, "argv", ["agent_runner.py", "--task", "test", "--run"])
    def test_live_run_requires_api_key(self):
        self.assertEqual(main(), 2)

    def test_dry_run_does_not_call_groq(self):
        with patch.object(sys, "argv", ["agent_runner.py", "--task", "dry run"]):
            with patch("src.agent_runner.call_groq") as call:
                self.assertEqual(main(), 0)
                call.assert_not_called()


if __name__ == "__main__":
    unittest.main()
