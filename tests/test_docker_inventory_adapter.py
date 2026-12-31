import unittest
from datetime import datetime, timezone

from orchestrator.docker_inventory_adapter import (
    DockerInventoryAdapterError,
    build_docker_inventory,
    build_docker_reconciliation_plan,
)


class FakeDockerProbe:
    def __init__(self, summaries, inspected, *, daemon_ids=None, inspect_error=None):
        self.summaries = summaries
        self.inspected = inspected
        self.daemon_ids = list(daemon_ids or ["daemon-A", "daemon-A"])
        self.inspect_error = inspect_error
        self.daemon_calls = 0
        self.list_calls = []
        self.inspect_calls = []

    def daemon_info(self):
        index = min(self.daemon_calls, len(self.daemon_ids) - 1)
        value = self.daemon_ids[index]
        self.daemon_calls += 1
        return {"ID": value}

    def list_containers(self, *, all_containers=True, limit=100):
        self.list_calls.append((all_containers, limit))
        return self.summaries

    def inspect_container(self, container_id):
        self.inspect_calls.append(container_id)
        if self.inspect_error:
            raise self.inspect_error
        return self.inspected[container_id]


class DockerInventoryAdapterTests(unittest.TestCase):
    def setUp(self):
        self.container_id = "a" * 64
        self.created = 1_700_000_000
        self.created_iso = datetime.fromtimestamp(
            self.created, tz=timezone.utc
        ).isoformat().replace("+00:00", "Z")
        self.labels = {
            "com.furniturepro.ai-developer.managed": "true",
            "com.furniturepro.ai-developer.namespace": "worker-sandbox-v1",
            "com.furniturepro.ai-developer.execution-id": "exec-123",
        }
        self.summary = {
            "Id": self.container_id,
            "State": "exited",
            "Created": self.created,
            "Labels": [f"{key}={value}" for key, value in self.labels.items()],
        }
        self.inspect = {
            "Id": self.container_id,
            "Created": self.created_iso,
            "State": {"Status": "exited"},
            "Config": {"Labels": dict(self.labels)},
        }

    def probe(self, **kwargs):
        return FakeDockerProbe(
            [self.summary], {self.container_id: self.inspect}, **kwargs
        )

    def test_builds_inventory_from_matching_list_and_full_inspect(self):
        probe = self.probe()
        inventory = build_docker_inventory(
            probe, expected_daemon_id="daemon-A"
        )
        self.assertEqual(len(inventory), 1)
        self.assertEqual(inventory[0].container_id, self.container_id)
        self.assertEqual(inventory[0].labels, self.labels)
        self.assertEqual(inventory[0].state, "exited")
        self.assertEqual(inventory[0].created_at, self.created)
        self.assertEqual(inventory[0].daemon_id, "daemon-A")
        self.assertEqual(probe.list_calls, [(True, 100)])
        self.assertEqual(probe.inspect_calls, [self.container_id])
        self.assertEqual(probe.daemon_calls, 2)

    def test_accepts_native_docker_engine_api_summary_label_mapping(self):
        summary = dict(self.summary, Labels=dict(self.labels))
        probe = FakeDockerProbe([summary], {self.container_id: self.inspect})
        inventory = build_docker_inventory(
            probe, expected_daemon_id="daemon-A"
        )
        self.assertEqual(len(inventory), 1)
        self.assertEqual(inventory[0].labels, self.labels)

    def test_empty_inventory_is_valid_and_daemon_is_rechecked(self):
        probe = FakeDockerProbe([], {})
        self.assertEqual(
            build_docker_inventory(probe, expected_daemon_id="daemon-A"), ()
        )
        self.assertEqual(probe.daemon_calls, 2)

    def test_rejects_unpinned_or_changing_daemon_identity(self):
        wrong_before = self.probe(daemon_ids=["other", "other"])
        with self.assertRaises(DockerInventoryAdapterError):
            build_docker_inventory(wrong_before, expected_daemon_id="daemon-A")
        self.assertEqual(wrong_before.list_calls, [])

        changed_after = self.probe(daemon_ids=["daemon-A", "other"])
        with self.assertRaises(DockerInventoryAdapterError):
            build_docker_inventory(changed_after, expected_daemon_id="daemon-A")

    def test_rejects_inventory_at_ceiling_as_potentially_truncated(self):
        probe = self.probe()
        with self.assertRaises(DockerInventoryAdapterError):
            build_docker_inventory(
                probe, expected_daemon_id="daemon-A", max_inventory=1
            )
        self.assertEqual(probe.inspect_calls, [])

    def test_rejects_duplicate_and_noncanonical_container_ids(self):
        duplicate = self.probe()
        duplicate.summaries = [self.summary, dict(self.summary)]
        with self.assertRaises(DockerInventoryAdapterError):
            build_docker_inventory(duplicate, expected_daemon_id="daemon-A")
        self.assertEqual(duplicate.inspect_calls, [])

        malformed = self.probe()
        malformed.summaries = [dict(self.summary, Id="short")]
        with self.assertRaises(DockerInventoryAdapterError):
            build_docker_inventory(malformed, expected_daemon_id="daemon-A")

    def test_rejects_inspect_identity_mismatch(self):
        probe = self.probe()
        probe.inspected[self.container_id] = dict(self.inspect, Id="b" * 64)
        with self.assertRaises(DockerInventoryAdapterError):
            build_docker_inventory(probe, expected_daemon_id="daemon-A")

    def test_rejects_state_creation_time_and_label_mismatches(self):
        cases = [
            dict(self.inspect, State={"Status": "running"}),
            dict(self.inspect, Created="2024-01-01T00:00:00Z"),
            dict(self.inspect, Config={"Labels": {**self.labels, "other": "value"}}),
        ]
        for inspected in cases:
            with self.subTest(inspected=inspected):
                probe = self.probe()
                probe.inspected[self.container_id] = inspected
                with self.assertRaises(DockerInventoryAdapterError):
                    build_docker_inventory(probe, expected_daemon_id="daemon-A")

    def test_rejects_malformed_summary_or_inspect_labels(self):
        probe = self.probe()
        probe.summaries = [dict(self.summary, Labels=["not-a-pair"])]
        with self.assertRaises(DockerInventoryAdapterError):
            build_docker_inventory(probe, expected_daemon_id="daemon-A")

        probe = self.probe()
        probe.inspected[self.container_id] = dict(
            self.inspect, Config={"Labels": {"invalid": 42}}
        )
        with self.assertRaises(DockerInventoryAdapterError):
            build_docker_inventory(probe, expected_daemon_id="daemon-A")

    def test_inspection_failure_discards_the_entire_inventory(self):
        probe = self.probe(inspect_error=OSError("simulated failure"))
        with self.assertRaises(DockerInventoryAdapterError):
            build_docker_inventory(probe, expected_daemon_id="daemon-A")

    def test_rejects_invalid_probe_and_inventory_limits(self):
        with self.assertRaises(DockerInventoryAdapterError):
            build_docker_inventory(object(), expected_daemon_id="daemon-A")
        probe = self.probe()
        for limit in (0, 101, True, 1.5):
            with self.subTest(limit=limit), self.assertRaises(
                DockerInventoryAdapterError
            ):
                build_docker_inventory(
                    probe, expected_daemon_id="daemon-A", max_inventory=limit
                )


    def test_composes_inventory_with_stopped_only_dry_run_planner(self):
        probe = self.probe()
        plan = build_docker_reconciliation_plan(
            probe, expected_daemon_id="daemon-A",
            now_epoch=self.created + 7200,
        )
        self.assertEqual(len(plan.candidates), 1)
        self.assertEqual(plan.candidates[0].container_id, self.container_id)
        self.assertEqual(plan.candidates[0].execution_id, "exec-123")
        self.assertTrue(plan.dry_run)
        self.assertEqual(plan.actions, ())

    def test_composed_plan_rejects_running_container_without_actions(self):
        probe = self.probe()
        probe.summary = dict(self.summary, State="running")
        probe.summaries = [probe.summary]
        probe.inspect = dict(self.inspect, State={"Status": "running"})
        probe.inspected[self.container_id] = probe.inspect
        plan = build_docker_reconciliation_plan(
            probe, expected_daemon_id="daemon-A",
            now_epoch=self.created + 7200,
        )
        self.assertEqual(plan.candidates, ())
        self.assertEqual(plan.rejected[0].reason, "container_not_stopped")
        self.assertEqual(plan.actions, ())


if __name__ == "__main__":
    unittest.main()
