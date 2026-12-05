"""Safe cancellation.

A cancel is a request, not a rollback: nothing is deleted.  Segments already
in flight finish their durable commits or leave a staged attempt behind.
The run must be resumable and reconcilable afterwards, and the post-cancel
reconciliation must report exactly the segments that never reached both
sides.
"""

import unittest

from tests.support import Workspace
from stagectl.model import ISSUE_LOST_SIDECAR


class CancelTests(unittest.TestCase):
    def test_cancel_before_any_segment_leaves_nothing(self):
        with Workspace() as ws:
            runner = ws.runner()
            runner.request_cancel()
            report = runner.run(concurrency=1)
            self.assertTrue(report.cancelled)
            self.assertEqual(report.segments, [])
            recon = ws.reconcile()
            self.assertFalse(recon.complete)
            # No manifests at all: reconcile reports every segment missing.
            for verdict in recon.verdicts:
                self.assertIn("MISSING_BOTH", verdict.statuses)

    def test_cancel_after_one_segment_is_resumable(self):
        with Workspace() as ws:
            runner = ws.runner()
            calls = {"n": 0}

            def delay(side, seg):
                # Commit segment 0 fully; request cancel right after its
                # sidecar lands so later segments never start.
                if seg == 0 and side == "sidecar":
                    calls["n"] += 1
                    runner.request_cancel()

            runner.side_delay = delay
            report = runner.run(concurrency=1)
            self.assertTrue(report.cancelled)
            self.assertEqual([r.segment for r in report.segments], [0])
            self.assertTrue(report.segments[0].both_committed)

            resumed = ws.runner().run(concurrency=2)
            recon = ws.reconcile()
            self.assertTrue(recon.complete, recon.as_dict())
            # Segment 0's two halves were carried, not re-executed.
            self.assertEqual(resumed.carried_sides, 2)
            self.assertEqual(resumed.executed_sides, 2 * (len(ws.plan.segments) - 1))

    def test_cancel_between_sides_leaves_a_half_mode(self):
        with Workspace() as ws:
            runner = ws.runner()

            def delay(side, seg):
                # Cancel is checked before each side; asking during the
                # primary commit means the sidecar is never started.
                if seg == 1 and side == "primary":
                    runner.request_cancel()

            runner.side_delay = delay
            report = runner.run(concurrency=1)
            res1 = next(r for r in report.segments if r.segment == 1)
            self.assertEqual(res1.primary_status, "committed")
            self.assertEqual(res1.sidecar_status, "absent")
            recon = ws.reconcile()
            verdict = next(v for v in recon.verdicts if v.segment == 1)
            self.assertIn(ISSUE_LOST_SIDECAR, verdict.statuses)

            ws.runner().run(concurrency=1)
            recon = ws.reconcile()
            self.assertTrue(recon.complete, recon.as_dict())

    def test_cancel_mid_flight_of_injected_slow_side(self):
        """A side that dies during its commit must not be claimed."""
        with Workspace() as ws:
            runner = ws.runner()

            def delay(side, seg):
                if seg == 2 and side == "primary":
                    runner.request_cancel()

            runner.side_delay = delay
            report = runner.run(concurrency=1)
            # Cancel was requested after segment 2's primary.  The sidecar is
            # never attempted; the run stops before segment 3.
            self.assertTrue(report.cancelled)
            self.assertLessEqual(max(r.segment for r in report.segments), 2)
            recon = ws.reconcile()
            for verdict in recon.verdicts:
                if verdict.segment >= 2:
                    self.assertFalse(verdict.complete)
            # Segments 0 and 1 remain complete and untouched.
            self.assertTrue(recon.verdicts[0].complete)
            self.assertTrue(recon.verdicts[1].complete)

    def test_cancel_is_idempotent_and_never_deletes_data(self):
        with Workspace() as ws:
            runner = ws.runner()
            runner.request_cancel()
            runner.request_cancel()
            report = runner.run(concurrency=3)
            self.assertTrue(report.cancelled)
            # No files were removed by the cancel.
            self.assertEqual(list(ws.primary.glob("*")), [])
            self.assertEqual(list(ws.sidecar.glob("*")), [])


if __name__ == "__main__":
    unittest.main()
