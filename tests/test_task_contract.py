import unittest

from orchestrator.task_contract import (
    ALLOWED_BASE_BRANCH,
    TARGET_REPOSITORY,
    TaskContractError,
    parse_task,
)


def valid_request():
    return {
        "task": "Audit the database migration tests.",
        "target_repository": TARGET_REPOSITORY,
        "base_branch": ALLOWED_BASE_BRANCH,
        "allowed_paths": ["shared/src/commonTest", "shared/src/commonMain"],
    }


class TaskContractTests(unittest.TestCase):
    def test_accepts_bounded_task_with_explicit_paths(self):
        spec = parse_task(valid_request())
        self.assertEqual(spec.target_repository, TARGET_REPOSITORY)
        self.assertEqual(spec.base_branch, ALLOWED_BASE_BRANCH)
        self.assertEqual(len(spec.allowed_paths), 2)

    def test_rejects_non_object(self):
        with self.assertRaises(TaskContractError):
            parse_task("not an object")

    def test_rejects_wrong_repository(self):
        request = valid_request()
        request["target_repository"] = "someone/else"
        with self.assertRaises(TaskContractError):
            parse_task(request)

    def test_rejects_main_as_base(self):
        request = valid_request()
        request["base_branch"] = "main"
        with self.assertRaises(TaskContractError):
            parse_task(request)

    def test_rejects_missing_paths(self):
        request = valid_request()
        request["allowed_paths"] = []
        with self.assertRaises(TaskContractError):
            parse_task(request)

    def test_rejects_parent_directory_traversal(self):
        request = valid_request()
        request["allowed_paths"] = ["shared/../../.git/config"]
        with self.assertRaises(TaskContractError):
            parse_task(request)

    def test_rejects_git_metadata_paths(self):
        for path in (".git/config", "shared/.GIT/config", r"shared\\.git\\config"):
            with self.subTest(path=path):
                request = valid_request()
                request["allowed_paths"] = [path]
                with self.assertRaises(TaskContractError):
                    parse_task(request)

    def test_rejects_windows_drive_and_alternate_stream_paths(self):
        for path in (r"C:\\Windows\\system.ini", "shared/file.txt:secret"):
            with self.subTest(path=path):
                request = valid_request()
                request["allowed_paths"] = [path]
                with self.assertRaises(TaskContractError):
                    parse_task(request)

    def test_rejects_control_characters_in_paths(self):
        request = valid_request()
        request["allowed_paths"] = ["shared/src/commonTest\nsecrets"]
        with self.assertRaises(TaskContractError):
            parse_task(request)

    def test_rejects_wildcards(self):
        request = valid_request()
        request["allowed_paths"] = ["shared/**/*.kt"]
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
