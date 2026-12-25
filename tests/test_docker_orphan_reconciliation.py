import unittest

from orchestrator.docker_orphan_reconciliation import (
    APP_LABEL, APP_NAMESPACE, EXECUTION_LABEL, NAMESPACE_LABEL,
    ContainerInventoryItem, DockerReconciliationError, plan_orphan_reconciliation,
)


class DockerOrphanReconciliationTests(unittest.TestCase):
    def item(self, cid, execution="task-1", *, state="exited", age=7200,
             finish_age=None, daemon="daemon-A", managed="true", namespace=APP_NAMESPACE):
        if finish_age is None:
            finish_age = age
        return ContainerInventoryItem(
            cid * 64,
            {
                APP_LABEL: managed,
                NAMESPACE_LABEL: namespace,
                EXECUTION_LABEL: execution,
            },
            state, 1_000_000 - age, daemon, 1_000_000 - finish_age,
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

    def test_long_lived_container_stopped_recently_is_not_stale(self):
        plan = self.plan([self.item("a", age=7 * 24 * 3600, finish_age=30)])
        self.assertEqual(plan.candidates, ())
        self.assertEqual(plan.rejected[0].reason, "container_not_stale")

    def test_finish_time_before_creation_is_rejected(self):
        item = self.item("a", age=7200, finish_age=9000)
        plan = self.plan([item])
        self.assertEqual(plan.candidates, ())
        self.assertEqual(plan.rejected[0].reason, "invalid_finish_time")

    def test_missing_finish_time_is_rejected(self):
        item = ContainerInventoryItem(
            "a" * 64,
            {APP_LABEL: "true", NAMESPACE_LABEL: APP_NAMESPACE, EXECUTION_LABEL: "task-1"},
            "exited", 900_000, "daemon-A",
        )
        plan = self.plan([item])
        self.assertEqual(plan.candidates, ())
        self.assertEqual(plan.rejected[0].reason, "invalid_finish_time")

    def test_duplicate_execution_ids_reject_all_duplicates(self):
        plan = self.plan([self.item("a"), self.item("b")])
        self.assertEqual(plan.candidates, ())
        self.assertEqual([x.reason for x in plan.rejected],
                         ["duplicate_execution_id", "duplicate_execution_id"])

    def test_duplicate_container_ids_reject_all_duplicate_inventory_rows(self):
        plan = self.plan([
            self.item("a", execution="task-a"),
            self.item("a", execution="task-b"),
        ])
        self.assertEqual(plan.candidates, ())
        self.assertEqual([x.reason for x in plan.rejected],
                         ["duplicate_container_id", "duplicate_container_id"])

    def test_untrusted_unhashable_container_state_is_rejected(self):
        item = ContainerInventoryItem(
            "a" * 64,
            {
                APP_LABEL: "true",
                NAMESPACE_LABEL: APP_NAMESPACE,
                EXECUTION_LABEL: "task-1",
            },
            ["exited"], 1_000_000 - 7200, "daemon-A",
        )
        plan = self.plan([item])
        self.assertEqual(plan.candidates, ())
        self.assertEqual(plan.rejected[0].reason, "unknown_container_state")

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
            "exited", 1_000_001, "daemon-A", 1_000_001,
        )
        self.assertEqual(self.plan([item]).rejected[0].reason, "invalid_finish_time")

    def test_negative_creation_time_is_rejected(self):
        item = ContainerInventoryItem(
            "a" * 64,
            {APP_LABEL: "true", NAMESPACE_LABEL: APP_NAMESPACE, EXECUTION_LABEL: "task-1"},
            "exited", 1, "daemon-A", -1,
        )
        self.assertEqual(self.plan([item]).rejected[0].reason, "invalid_creation_time")

    def test_candidate_limit_is_enforced(self):
        plan = self.plan([self.item("a", "task-a"), self.item("b", "task-b")],
                         max_candidates=1)
        self.assertEqual(len(plan.candidates), 1)
        self.assertEqual(plan.rejected[0].reason, "candidate_limit_reached")

    def test_inventory_and_dry_run_bounds_are_mandatory(self):
        with self.assertRaises(DockerReconciliationError):
            self.plan([self.item("a")], dry_run=False)
        with self.assertRaises(DockerReconciliationError):
            self.plan([self.item("a")], max_inventory=0)


if __name__ == "__main__":
    unittest.main()
