"""Half-commit, resume and duplicate-task scenarios.

Each test drives the runner with an injected fault, then asserts two things:
what the ledger/disk left behind, and what reconciliation says about it.
The second is the important one: reconciliation must never report clean
when the two sides disagree.
"""

import unittest

from tests.support import Workspace
from stagectl.model import (
    ISSUE_DUPLICATE_PRIMARY,
    ISSUE_DUPLICATE_SIDECAR,
    ISSUE_STAGED,
    ISSUE_TORN,
)
from stagectl.sinks import FaultSpec


class HalfCommitTests(unittest.TestCase):
    def test_primary_commits_then_sidecar_dies_after_data(self):
        """Primary is durable, sidecar leaves data without an ack."""
        with Workspace() as ws:
            ws.runner(fault=FaultSpec("sidecar", 1, "after_data")).run(concurrency=1)
            # No resume yet: reconciliation must notice the sidecar half.
            recon = ws.reconcile()
            verdict = next(v for v in recon.verdicts if v.segment == 1)
            self.assertIn(ISSUE_STAGED, verdict.statuses)
            self.assertFalse(verdict.complete)
            self.assertFalse(recon.complete)
            # The other four segments are untouched and clean.
            clean = [v for v in recon.verdicts if v.clean]
            self.assertEqual(len(clean), 4)

    def test_sidecar_torn_record_is_reported_as_unreadable(self):
        """A torn JSONL tail must not be silently truncated into a clean file."""
        with Workspace(reject_every=1) as ws:  # every line rejected -> >1 record
            run = ws.runner(fault=FaultSpec("sidecar", 0, "torn"))
            report = run.run(concurrency=1)
            res = next(r for r in report.segments if r.segment == 0)
            self.assertEqual(res.primary_status, "committed")
            self.assertEqual(res.sidecar_status, "unreadable")
            recon = ws.reconcile()
            verdict = next(v for v in recon.verdicts if v.segment == 0)
            self.assertIn(ISSUE_TORN, verdict.statuses)
            self.assertFalse(verdict.complete)

    def test_primary_data_without_ack_is_staged_not_promoted(self):
        with Workspace() as ws:
            run = ws.runner(fault=FaultSpec("primary", 2, "after_data"))
            run.run(concurrency=1)
            recon = ws.reconcile()
            verdict = next(v for v in recon.verdicts if v.segment == 2)
            self.assertIn(ISSUE_STAGED, verdict.statuses)
            self.assertFalse(verdict.primary_committed)
            self.assertFalse(recon.complete)


class ResumeTests(unittest.TestCase):
    def test_resume_executes_only_the_missing_side(self):
        """A committed primary half is carried, never re-executed."""
        with Workspace() as ws:
            run = ws.runner(fault=FaultSpec("sidecar", 1, "before_data"))
            first = run.run(concurrency=1)
            self.assertEqual(first.executed_sides, 10)  # first pass touched both
            self.assertTrue(any(r.error for r in first.segments))

            second = ws.runner().run(concurrency=1)
            # Segments other than 1 were fully committed in pass one and are
            # carried; segment 1 re-runs only the sidecar side.
            self.assertEqual(second.carried_sides, 9)
            self.assertEqual(second.executed_sides, 1)
            recon = ws.reconcile()
            self.assertTrue(recon.complete, [v.as_dict() for v in recon.verdicts if not v.clean])

    def test_resume_carries_by_origin_token(self):
        with Workspace() as ws:
            ws.runner(fault=FaultSpec("sidecar", 0, "before_data")).run(concurrency=1)
            second = ws.runner().run(concurrency=1)
            res0 = next(r for r in second.segments if r.segment == 0)
            self.assertIn("primary", res0.carried)
            self.assertIn("sidecar", res0.executed)
            # The carried coord must reference the *original* attempt and token.
            self.assertEqual(res0.primary_coord["attempt"], 0)
            self.assertEqual(res0.attempt, 1)

    def test_crash_mid_run_then_full_resume_reconciles_cleanly(self):
        with Workspace(n=40, segment_size=4) as ws:
            runner = ws.runner(fault=FaultSpec("primary", 3, "after_ack"))
            runner.run(concurrency=1)
            second = ws.runner().run(concurrency=1)
            recon = ws.reconcile()
            self.assertTrue(recon.complete, recon.as_dict())
            self.assertEqual(recon.primary_rows + recon.rejected_rows, 40)
            self.assertEqual(second.complete_after, len(ws.plan.segments))


class DuplicateTaskTests(unittest.TestCase):
    def test_restart_at_different_concurrency_creates_duplicate_commits(self):
        """A duplicate task with a different worker count must be detectable.

        Both passes record physically distinct attempts.  Reconciliation
        flags the second physical commit rather than double-counting it.
        """
        with Workspace() as ws:
            ws.runner().run(concurrency=1)
            restart = ws.runner()
            # restart=True ignores the frontier, re-executing every side.
            restart.run(concurrency=3, restart=True)
            recon = ws.reconcile()
            verdict = recon.verdicts[0]
            self.assertTrue(
                any(issue in verdict.statuses for issue in (ISSUE_DUPLICATE_PRIMARY, ISSUE_DUPLICATE_SIDECAR)),
                verdict.as_dict(),
            )
            # Reconciliation still reports the correct *content* totals:
            # it observes only the head lineage, not every file on disk.
            self.assertEqual(recon.primary_rows + recon.rejected_rows, 20)

    def test_duplicate_task_does_not_change_plan_digest(self):
        with Workspace() as ws:
            first = ws.runner().run(concurrency=1)
            second = ws.runner().run(concurrency=4, restart=True)
            self.assertEqual(first.plan_digest, second.plan_digest)

    def test_partial_duplicate_worker_reports_idempotent_carry(self):
        """Two schedulers running concurrently must not double-execute.

        The frontier is read at segment start, so a scheduler that loses the
        race carries the winner's commit instead of rewriting it.
        """
        with Workspace(n=40, segment_size=4) as ws:
            a = ws.runner(runner_name="A")
            b = ws.runner(runner_name="B")
            # Run A fully first; B must then find every side already committed.
            a.run(concurrency=2)
            rb = b.run(concurrency=3)
            self.assertEqual(rb.executed_sides, 0)
            self.assertEqual(rb.carried_sides, 2 * len(ws.plan.segments))
            recon = ws.reconcile()
            self.assertTrue(recon.clean, recon.as_dict())


if __name__ == "__main__":
    unittest.main()
