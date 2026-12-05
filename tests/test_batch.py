"""The grouped-commit baseline: correctness and its failure/recovery shape."""

import unittest

from tests.support import Workspace
from stagectl.batch import BatchRunner
from stagectl.reconcile import reconcile_grouped_plan
from stagectl.sinks import FaultSpec


class GroupedCommitTests(unittest.TestCase):
    def _batch(self, ws, **kwargs):
        return BatchRunner(
            plan=ws.plan,
            source=ws.source,
            primary_root=ws.primary,
            sidecar_root=ws.sidecar,
            ledger=ws.ledger,
            runner_name="batch",
            **kwargs,
        )

    def _recon(self, ws):
        return reconcile_grouped_plan(
            plan=ws.plan,
            source=ws.source,
            ledger_records=ws.ledger.history(),
            primary_root=ws.primary,
            sidecar_root=ws.sidecar,
        )

    def test_clean_run_is_complete_and_reconciles(self):
        with Workspace(n=40, segment_size=4) as ws:
            report = self._batch(ws).run(concurrency=3)
            self.assertEqual(report.complete_after, len(ws.plan.segments))
            recon = self._recon(ws)
            self.assertTrue(recon.complete, recon.as_dict())
            self.assertEqual(recon.primary_rows + recon.rejected_rows, 40)

    def test_failed_group_exposes_no_half(self):
        """Without the group marker, both data files are staged, not visible."""
        with Workspace(n=40, segment_size=4) as ws:
            report = self._batch(ws, fault=FaultSpec("primary", 2, "after_data")).run(concurrency=2)
            recon = self._recon(ws)
            verdict = next(v for v in recon.verdicts if v.segment == 2)
            self.assertIn("STAGED_DATA", verdict.statuses)
            self.assertFalse(verdict.primary_committed)
            self.assertFalse(verdict.sidecar_committed)
            # The primary file exists on disk yet carries no authority.
            self.assertGreater(verdict.primary_rows, 0)
            self.assertFalse(recon.complete)

    def test_torn_sidecar_poisons_the_group(self):
        """A good primary half cannot rescue a torn sidecar in group mode."""
        with Workspace(n=40, segment_size=4, reject_every=1) as ws:
            report = self._batch(ws, fault=FaultSpec("sidecar", 1, "torn")).run(concurrency=1)
            recon = self._recon(ws)
            verdict = next(v for v in recon.verdicts if v.segment == 1)
            self.assertIn("TORN_RECORD", verdict.statuses)
            self.assertFalse(verdict.complete)

    def test_retry_replays_the_whole_group(self):
        with Workspace(n=40, segment_size=4) as ws:
            self._batch(ws, fault=FaultSpec("sidecar", 1, "after_data")).run(concurrency=2)
            retry = self._batch(ws).run(concurrency=2)
            # Exactly the failed segment is retried, and it retries both sides.
            self.assertEqual(retry.executed_sides, 2)
            self.assertEqual(self._recon(ws).segments_complete, len(ws.plan.segments))

    def test_crash_after_marker_is_durable_but_ledger_blind(self):
        """The marker is the durable decision; losing the ledger after it is a replay.

        Reconciliation reads the marker from disk, so it correctly reports the
        group as complete.  The runner's frontier, however, is derived from
        the ledger, so a retry cannot see that decision and replays the
        segment.  This is the coupling cost: the decision write and the
        record of it are two separate steps.
        """
        with Workspace(n=20, segment_size=4) as ws:
            report = self._batch(ws, fault=FaultSpec("group", 0, "after_data")).run(concurrency=1)
            # Disk truth: the group is durable and reconciliation says so.
            self.assertTrue(self._recon(ws).complete)
            # Ledger truth: the decision was not recorded, so the runner
            # believes one segment is outstanding.
            self.assertEqual(report.complete_after, len(ws.plan.segments) - 1)
            retry = self._batch(ws).run(concurrency=1)
            self.assertEqual(retry.executed_sides, 2)  # redundant replay
            self.assertTrue(self._recon(ws).complete)

    def test_crash_before_marker_forces_full_replay(self):
        with Workspace(n=20, segment_size=4) as ws:
            self._batch(ws, fault=FaultSpec("group", 0, "before_data")).run(concurrency=1)
            recon = self._recon(ws)
            self.assertFalse(recon.complete)
            omitted = next(v for v in recon.verdicts if v.segment == 0)
            self.assertIn("STAGED_DATA", omitted.statuses)
            retry = self._batch(ws).run(concurrency=1)
            self.assertEqual(retry.executed_sides, 2)  # both sides replayed
            self.assertTrue(self._recon(ws).complete)


if __name__ == "__main__":
    unittest.main()
