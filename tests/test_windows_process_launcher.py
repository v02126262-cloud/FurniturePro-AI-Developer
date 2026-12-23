import unittest

from orchestrator.windows_process_launcher import (
    WindowsLaunchError,
    launch_suspended_in_job,
)


class FakeWindowsApi:
    def __init__(self, fail_at=None):
        self.fail_at = fail_at
        self.failures = set(fail_at) if isinstance(fail_at, (set, tuple, list)) else ({fail_at} if fail_at else set())
        self.calls = []
        self.closed = []
        self.next_handles = iter((10, 11, 12))

    def _call(self, name, *args):
        self.calls.append((name, *args))
        if name in self.failures:
            raise OSError("injected " + name)

    def create_process_suspended(self, *args):
        self._call("create_process_suspended", *args)
        return 10, 11

    def create_job(self):
        self._call("create_job")
        return 12

    def configure_kill_on_close(self, job):
        self._call("configure_kill_on_close", job)

    def assign_process_to_job(self, job, process):
        self._call("assign_process_to_job", job, process)

    def resume_primary_thread(self, thread):
        self._call("resume_primary_thread", thread)

    def terminate_process(self, process, code):
        self._call("terminate_process", process, code)

    def terminate_job(self, job, code):
        self._call("terminate_job", job, code)

    def wait_process(self, process, timeout):
        self._call("wait_process", process, timeout)
        return True

    def wait_job_empty(self, job, timeout):
        self._call("wait_job_empty", job, timeout)
        return True

    def get_exit_code(self, process):
        self._call("get_exit_code", process)
        return 0

    def close_handle(self, handle):
        self._call("close_handle", handle)
        self.closed.append(handle)


class WindowsLaunchTransactionTests(unittest.TestCase):
    def launch(self, api):
        return launch_suspended_in_job(
            api,
            (r"C:\Program Files\worker.exe", "--child"),
            cwd=r"C:\FurniturePro",
            environment={"WORKER_MODE": "test"},
            stdin_read=21,
            stdout_write=22,
            stderr_write=23,
        )

    def names(self, api):
        return [call[0] for call in api.calls]

    def test_assignment_precedes_resume_and_returns_owned_handles(self):
        api = FakeWindowsApi()
        resources = self.launch(api)
        names = self.names(api)
        self.assertLess(names.index("create_process_suspended"), names.index("create_job"))
        self.assertLess(names.index("configure_kill_on_close"), names.index("assign_process_to_job"))
        self.assertLess(names.index("assign_process_to_job"), names.index("resume_primary_thread"))
        self.assertEqual((resources.process, resources.thread, resources.job), (10, 11, 12))
        resources.close()
        resources.close()
        self.assertCountEqual(api.closed, [10, 11, 12])

    def test_resource_close_attempts_all_handles_and_never_retries_ambiguous_failure(self):
        class CloseFailingApi(FakeWindowsApi):
            def __init__(self):
                super().__init__()
                self.close_attempts = []
                self.failed = False

            def close_handle(self, handle):
                self.close_attempts.append(handle)
                if handle == 11 and not self.failed:
                    self.failed = True
                    raise OSError("injected ambiguous close failure")
                self.closed.append(handle)

        api = CloseFailingApi()
        resources = self.launch(api)
        with self.assertRaises(WindowsLaunchError):
            resources.close()
        self.assertEqual(api.close_attempts, [11, 10, 12])
        self.assertCountEqual(api.closed, [10, 12])
        resources.close()
        self.assertEqual(api.close_attempts, [11, 10, 12])

    def test_assignment_failure_never_resumes_and_reaps_suspended_child(self):
        api = FakeWindowsApi("assign_process_to_job")
        with self.assertRaises(WindowsLaunchError):
            self.launch(api)
        names = self.names(api)
        self.assertNotIn("resume_primary_thread", names)
        self.assertIn("terminate_process", names)
        self.assertIn("wait_process", names)
        self.assertIn("terminate_job", names)
        self.assertIn("wait_job_empty", names)
        self.assertCountEqual(api.closed, [10, 11, 12])

    def test_resume_failure_terminates_job_and_confirms_empty(self):
        api = FakeWindowsApi("resume_primary_thread")
        with self.assertRaises(WindowsLaunchError):
            self.launch(api)
        names = self.names(api)
        self.assertIn("terminate_job", names)
        self.assertIn("wait_job_empty", names)
        self.assertIn("wait_process", names)
        self.assertCountEqual(api.closed, [10, 11, 12])

    def test_job_configuration_failure_reaps_unassigned_suspended_child(self):
        api = FakeWindowsApi("configure_kill_on_close")
        with self.assertRaises(WindowsLaunchError):
            self.launch(api)
        names = self.names(api)
        self.assertNotIn("assign_process_to_job", names)
        self.assertNotIn("resume_primary_thread", names)
        self.assertIn("terminate_process", names)
        self.assertCountEqual(api.closed, [10, 11, 12])

    def test_job_creation_failure_reaps_suspended_process(self):
        api = FakeWindowsApi("create_job")
        with self.assertRaises(WindowsLaunchError):
            self.launch(api)
        names = self.names(api)
        self.assertIn("terminate_process", names)
        self.assertIn("wait_process", names)
        self.assertNotIn("terminate_job", names)
        self.assertCountEqual(api.closed, [10, 11])

    def test_invalid_zero_thread_handle_is_not_closed_during_rollback(self):
        class InvalidThreadApi(FakeWindowsApi):
            def create_process_suspended(self, *args):
                self._call("create_process_suspended", *args)
                return 10, 0

        api = InvalidThreadApi()
        with self.assertRaises(WindowsLaunchError):
            self.launch(api)
        self.assertIn(("terminate_process", 10, 1), api.calls)
        self.assertIn(("wait_process", 10, 5000), api.calls)
        self.assertEqual(api.closed, [10])

    def test_invalid_zero_process_handle_does_not_trigger_process_cleanup(self):
        class InvalidProcessApi(FakeWindowsApi):
            def create_process_suspended(self, *args):
                self._call("create_process_suspended", *args)
                return 0, 11

        api = InvalidProcessApi()
        with self.assertRaises(WindowsLaunchError):
            self.launch(api)
        names = self.names(api)
        self.assertNotIn("terminate_process", names)
        self.assertNotIn("wait_process", names)
        self.assertEqual(api.closed, [11])

    def test_process_creation_failure_does_not_attempt_process_cleanup(self):
        api = FakeWindowsApi("create_process_suspended")
        with self.assertRaises(WindowsLaunchError):
            self.launch(api)
        self.assertEqual(self.names(api), ["create_process_suspended"])
        self.assertEqual(api.closed, [])

    def test_invalid_environment_is_rejected_before_os_calls(self):
        api = FakeWindowsApi()
        with self.assertRaises(ValueError):
            launch_suspended_in_job(
                api, ("worker.exe",), cwd="C:\\work",
                environment={"BAD=NAME": "value"}, stdin_read=1,
                stdout_write=2, stderr_write=3,
            )
        self.assertEqual(api.calls, [])

    def test_invalid_command_line_is_rejected_before_os_calls(self):
        api = FakeWindowsApi()
        with self.assertRaises(ValueError):
            launch_suspended_in_job(
                api, ("worker.exe", "bad\x00arg"), cwd="C:\\work",
                environment={}, stdin_read=1, stdout_write=2, stderr_write=3,
            )
        self.assertEqual(api.calls, [])

    def test_job_termination_failure_does_not_skip_direct_process_fallback(self):
        api = FakeWindowsApi({"resume_primary_thread", "terminate_job"})
        with self.assertRaises(WindowsLaunchError):
            self.launch(api)
        names = self.names(api)
        self.assertIn("terminate_process", names)
        self.assertIn("wait_process", names)
        self.assertIn("close_handle", names)
        self.assertCountEqual(api.closed, [10, 11, 12])

    def test_job_empty_wait_failure_does_not_skip_direct_process_fallback(self):
        api = FakeWindowsApi({"resume_primary_thread", "wait_job_empty"})
        with self.assertRaises(WindowsLaunchError):
            self.launch(api)
        names = self.names(api)
        self.assertIn("terminate_process", names)
        self.assertIn("wait_process", names)
        self.assertCountEqual(api.closed, [10, 11, 12])



    def test_case_insensitive_duplicate_environment_names_are_rejected(self):
        api = FakeWindowsApi()
        with self.assertRaises(ValueError):
            launch_suspended_in_job(
                api, ("worker.exe",), cwd="C:\\work",
                environment={"Path": "one", "PATH": "two"}, stdin_read=1,
                stdout_write=2, stderr_write=3,
            )
        self.assertEqual(api.calls, [])


    def test_primary_launch_error_is_preserved_when_rollback_also_fails(self):
        class PrimaryAndRollbackFailingApi(FakeWindowsApi):
            def configure_kill_on_close(self, job):
                self._call("configure_kill_on_close", job)

            def terminate_process(self, process, code):
                self._call("terminate_process", process, code)

        api = PrimaryAndRollbackFailingApi(
            {"configure_kill_on_close", "terminate_process"}
        )
        with self.assertRaises(WindowsLaunchError) as raised:
            self.launch(api)
        self.assertIsInstance(raised.exception.__cause__, OSError)
        self.assertIn("injected configure_kill_on_close", str(raised.exception.__cause__))
        self.assertTrue(any("Rollback failure" in note for note in getattr(raised.exception, "__notes__", [])))
        self.assertIn("wait_process", self.names(api))
        self.assertCountEqual(api.closed, [10, 11, 12])

    def test_suspended_process_wait_is_attempted_when_termination_fails(self):
        api = FakeWindowsApi({"create_job", "terminate_process"})
        with self.assertRaises(WindowsLaunchError):
            self.launch(api)
        names = self.names(api)
        self.assertIn("terminate_process", names)
        self.assertIn("wait_process", names)
        self.assertCountEqual(api.closed, [10, 11])

    def test_suspended_process_handles_are_closed_when_exit_confirmation_fails(self):
        class WaitFailingApi(FakeWindowsApi):
            def wait_process(self, process, timeout):
                self._call("wait_process", process, timeout)
                raise OSError("injected wait failure")

        api = WaitFailingApi("create_job")
        with self.assertRaises(WindowsLaunchError):
            self.launch(api)
        self.assertIn("terminate_process", self.names(api))
        self.assertIn("wait_process", self.names(api))
        self.assertCountEqual(api.closed, [10, 11])

if __name__ == "__main__":
    unittest.main()
