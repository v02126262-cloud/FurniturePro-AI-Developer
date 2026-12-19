import unittest

from orchestrator.task_contract import TaskContractError, parse_task


def valid_request():
    return {
        "task": "Design a reliable data import module.",
        "project": "Sample Project",
        "allowed_paths": ["src", "tests"],
    }


class TaskContractTests(unittest.TestCase):
    def test_accepts_bounded_project_task(self):
        spec = parse_task(valid_request())
        self.assertEqual(spec.project, "Sample Project")
        self.assertEqual(spec.allowed_paths, ("src", "tests"))

    def test_priority_defaults_to_zero_and_accepts_bounded_integer(self):
        self.assertEqual(parse_task(valid_request()).priority, 0)
        request = valid_request()
        request["priority"] = 1000
        self.assertEqual(parse_task(request).priority, 1000)

    def test_rejects_invalid_priority_values(self):
        for value in (-1001, 1001, True, 1.5, "10", None):
            with self.subTest(value=value):
                request = valid_request()
                request["priority"] = value
                with self.assertRaises(TaskContractError):
                    parse_task(request)

    def test_rejects_non_object(self):
        with self.assertRaises(TaskContractError):
            parse_task("not an object")

    def test_rejects_missing_project(self):
        request = valid_request()
        request.pop("project")
        with self.assertRaises(TaskContractError):
            parse_task(request)

    def test_rejects_missing_paths(self):
        request = valid_request()
        request["allowed_paths"] = []
        with self.assertRaises(TaskContractError):
            parse_task(request)

    def test_rejects_parent_directory_traversal(self):
        request = valid_request()
        request["allowed_paths"] = ["src/../../.git/config"]
        with self.assertRaises(TaskContractError):
            parse_task(request)

    def test_rejects_git_metadata_paths(self):
        for path in (".git/config", "src/.GIT/config", r"src\.git\config"):
            with self.subTest(path=path):
                request = valid_request()
                request["allowed_paths"] = [path]
                with self.assertRaises(TaskContractError):
                    parse_task(request)

    def test_rejects_windows_drive_and_alternate_stream_paths(self):
        for path in (r"C:\Windows\system.ini", "src/file.txt:secret"):
            with self.subTest(path=path):
                request = valid_request()
                request["allowed_paths"] = [path]
                with self.assertRaises(TaskContractError):
                    parse_task(request)

    def test_rejects_control_characters_in_paths(self):
        request = valid_request()
        request["allowed_paths"] = ["src/tests\nsecrets"]
        with self.assertRaises(TaskContractError):
            parse_task(request)

    def test_rejects_wildcards(self):
        request = valid_request()
        request["allowed_paths"] = ["src/**/*.py"]
        with self.assertRaises(TaskContractError):
            parse_task(request)

    def test_rejects_oversized_task(self):
        request = valid_request()
        request["task"] = "x" * 4_001
        with self.assertRaises(TaskContractError):
            parse_task(request)

    def test_deduplicates_paths_without_reordering(self):
        request = valid_request()
        request["allowed_paths"] = ["a/b", "a/b", "c/d"]
        self.assertEqual(parse_task(request).allowed_paths, ("a/b", "c/d"))


if __name__ == "__main__":
    unittest.main()
