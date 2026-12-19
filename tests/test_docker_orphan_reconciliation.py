import unittest

from orchestrator.docker_orphan_reconciliation import (
    APP_LABEL, APP_NAMESPACE, EXECUTION_LABEL, NAMESPACE_LABEL,
    ContainerInventoryItem, DockerReconciliationError, plan_orphan_reconciliation,
)


class DockerOrphanReconciliationTests(unittest.TestCase):
    def item(self, cid, execution="task-1", *, state="exited", age=7200,
             daemon="daemon-A", managed="true", namespace=APP_NAMESPACE):
        return ContainerInventoryItem(
            cid * 64,
            {
                APP_LABEL: managed,
                NAMESPACE_LABEL: namespace,
                EXECUTION_LABEL: execution,
            },
            state, 1_000_000 - age, daemon,
        )

    def plan(self, items, **kwargs):
        return plan_orphan_reconciliation(
            items, expected_daemon_id="daemon-A", now_epoch=1_000_000, **kwargs,
        )

    def test_only_stale_owned_stopped_unique_container_is_candidate(self):
        plan = self.plan([self.item("a")])
        self.assertEqual(len(plan.candidates), 1)
        self.assertEqual(plan.candidates[0].execution_id, "task-1")
        self.assertEqual(plan.actions, ())
        self.assertTrue(plan.dry_run)

    def test_foreign_or_unlabelled_containers_are_rejected(self):
        items = [
            self.item("a", managed="false"),
            self.item("b", namespace="other"),
            ContainerInventoryItem("c" * 64, {}, "exited", 1, "daemon-A"),
        ]
        plan = self.plan(items)
        self.assertEqual(plan.candidates, ())
        self.assertEqual(len(plan.rejected), 3)

    def test_daemon_mismatch_is_rejected(self):
        plan = self.plan([self.item("a", daemon="other-daemon")])
        self.assertEqual(plan.candidates, ())
        self.assertEqual(plan.rejected[0].reason, "daemon_identity_mismatch")

    def test_running_and_recent_containers_are_not_candidates(self):
        plan = self.plan([
            self.item("a", state="running"),
            self.item("b", age=30),
        ])
        self.assertEqual(plan.candidates, ())
        self.assertEqual({x.reason for x in plan.rejected},
                         {"container_not_stopped", "container_not_stale"})

    def test_duplicate_execution_ids_reject_all_duplicates(self):
        plan = self.plan([self.item("a"), self.item("b")])
        self.assertEqual(plan.candidates, ())
        self.assertEqual([x.reason for x in plan.rejected],
                         ["duplicate_execution_id", "duplicate_execution_id"])

    def test_invalid_container_id_and_execution_id_fail_closed(self):
        bad_id = ContainerInventoryItem("not-an-id", {}, "exited", 1, "daemon-A")
        bad_exec = self.item("b", execution="../bad")
        plan = self.plan([bad_id, bad_exec])
        self.assertEqual(plan.candidates, ())
        self.assertEqual({x.reason for x in plan.rejected},
                         {"invalid_container_id", "missing_or_invalid_execution_id"})

    def test_future_creation_time_is_rejected(self):
        item = ContainerInventoryItem(
            "a" * 64,
            {APP_LABEL: "true", NAMESPACE_LABEL: APP_NAMESPACE, EXECUTION_LABEL: "task-1"},
            "exited", 1_000_001, "daemon-A",
        )
        self.assertEqual(self.plan([item]).rejected[0].reason, "invalid_creation_time")

    def test_candidate_limit_is_enforced(self):
        plan = self.plan([self.item("a", "task-a"), self.item("b", "task-b")],
                         max_candidates=1)
        self.assertEqual(len(plan.candidates), 1)
        self.assertEqual(plan.rejected[0].reason, "candidate_limit_reached")


    def test_build_plan_inspects_exact_ids_and_uses_inspect_labels_and_state(self):
        from datetime import datetime, timezone
        from orchestrator.docker_orphan_reconciliation import build_reconciliation_plan

        created = datetime.fromtimestamp(1_000_000 - 7200, timezone.utc).isoformat()
        container_id = "a" * 64

        class Probe:
            def __init__(self):
                self.inspected = []

            def daemon_info(self):
                return {"ID": "daemon-A"}

            def list_containers(self, *, all_containers, limit):
                self.assertions = (all_containers, limit)
                return ({"Id": container_id, "Labels": {"spoofed": "summary"}},)

            def inspect_container(self, exact_id):
                self.inspected.append(exact_id)
                return {
                    "Id": container_id,
                    "Created": created,
                    "Config": {"Labels": {
                        APP_LABEL: "true",
                        NAMESPACE_LABEL: APP_NAMESPACE,
                        EXECUTION_LABEL: "task-1",
                    }},
                    "State": {"Status": "exited"},
                }

        probe = Probe()
        plan = build_reconciliation_plan(probe, now_epoch=1_000_000)
        self.assertEqual(probe.inspected, [container_id])
        self.assertEqual(probe.assertions, (True, 100))
        self.assertEqual(len(plan.candidates), 1)
        self.assertEqual(plan.candidates[0].container_id, container_id)
        self.assertTrue(plan.dry_run)
        self.assertEqual(plan.actions, ())

    def test_build_plan_fails_closed_on_inspect_id_mismatch(self):
        from orchestrator.docker_orphan_reconciliation import build_reconciliation_plan

        class Probe:
            def daemon_info(self):
                return {"ID": "daemon-A"}

            def list_containers(self, *, all_containers, limit):
                return ({"Id": "a" * 64},)

            def inspect_container(self, exact_id):
                return {"Id": "b" * 64}

        with self.assertRaises(DockerReconciliationError):
            build_reconciliation_plan(Probe(), now_epoch=1_000_000)

    def test_build_plan_fails_closed_on_missing_daemon_identity_or_bad_timestamp(self):
        from orchestrator.docker_orphan_reconciliation import build_reconciliation_plan

        class NoDaemon:
            def daemon_info(self):
                return {"ID": ""}

            def list_containers(self, *, all_containers, limit):
                return ()

            def inspect_container(self, exact_id):
                return {}

        with self.assertRaises(DockerReconciliationError):
            build_reconciliation_plan(NoDaemon(), now_epoch=1_000_000)

        class BadTimestamp(NoDaemon):
            def daemon_info(self):
                return {"ID": "daemon-A"}

            def list_containers(self, *, all_containers, limit):
                return ({"Id": "c" * 64},)

            def inspect_container(self, exact_id):
                return {
                    "Id": exact_id,
                    "Created": "not-a-date",
                    "Config": {"Labels": {}},
                    "State": {"Status": "exited"},
                }

        with self.assertRaises(DockerReconciliationError):
            build_reconciliation_plan(BadTimestamp(), now_epoch=1_000_000)

    def test_inventory_and_dry_run_bounds_are_mandatory(self):
        with self.assertRaises(DockerReconciliationError):
            self.plan([self.item("a")], dry_run=False)
        with self.assertRaises(DockerReconciliationError):
            self.plan([self.item("a")], max_inventory=0)


if __name__ == "__main__":
    unittest.main()
