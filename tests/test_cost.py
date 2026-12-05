"""Pin the cost comparison: the decoupled strategy must not be cheaper by accident.

The point of the comparison is a stable ordering, not exact numbers:

* on a clean run both strategies execute the same sides; grouped commit
  costs at least as many durability barriers (it has an extra marker write);
* after one half-failure, decoupled re-runs only the missing side and
  reuses the durable half; grouped replays the whole segment's two sides;
* in the faulted segment, decoupled exposes the durable half immediately
  while grouped exposes nothing until the group marker exists.
"""

import unittest

from tests.support import Workspace
from stagectl.sinks import FaultSpec


class CostComparisonTests(unittest.TestCase):
    def test_clean_run_grouped_pays_more_barriers(self):
        import tempfile
        from pathlib import Path
        from stagectl.bench import run_decoupled, run_grouped

        with Workspace(n=40, segment_size=4) as ws:
            base = Path(tempfile.mkdtemp(prefix="stagectl-cost-"))
            dec = run_decoupled(plan=ws.plan, source=ws.source, root=base / "d", fault=None, concurrency=2)
            grp = run_grouped(plan=ws.plan, source=ws.source, root=base / "g", fault=None, concurrency=2)
            self.assertEqual(dec.first_pass_executed, grp.first_pass_executed)
            self.assertEqual(dec.resume_executed, 0)
            self.assertEqual(grp.resume_executed, 0)
            self.assertGreaterEqual(grp.fsyncs, dec.fsyncs)

    def test_half_failure_rerun_cost_differs(self):
        import tempfile
        from pathlib import Path
        from stagectl.bench import run_decoupled, run_grouped

        with Workspace(n=40, segment_size=4) as ws:
            base = Path(tempfile.mkdtemp(prefix="stagectl-cost-"))
            fault = FaultSpec("sidecar", 2, "after_data")
            dec = run_decoupled(plan=ws.plan, source=ws.source, root=base / "d", fault=fault, concurrency=2)
            grp = run_grouped(plan=ws.plan, source=ws.source, root=base / "g", fault=fault, concurrency=2)
            self.assertEqual(dec.complete_after_resume, len(ws.plan.segments))
            self.assertEqual(grp.complete_after_resume, len(ws.plan.segments))
            # Decoupled: the primary half was durable, so one rerun suffices.
            self.assertEqual(dec.resume_executed, 1)
            # Grouped: the whole segment is replayed, both sides.
            self.assertEqual(grp.resume_executed, 2)
            # Visibility: the durable half is readable immediately, the
            # grouped strategy exposes nothing until both sides + marker exist.
            self.assertEqual(dec.visible_in_failed, 1)
            self.assertEqual(grp.visible_in_failed, 0)
            # In the grouped run the surviving primary file is stranded with
            # no independent acknowledgement to build on.
            self.assertGreaterEqual(grp.stranded_readable, dec.stranded_readable)

    def test_both_reconcile_to_the_same_content(self):
        import tempfile
        from pathlib import Path
        from stagectl.bench import run_decoupled, run_grouped
        from stagectl.reconcile import reconcile_grouped_plan, reconcile_plan
        from stagectl.storage import Ledger

        with Workspace(n=40, segment_size=4) as ws:
            base = Path(tempfile.mkdtemp(prefix="stagectl-cost-"))
            fault = FaultSpec("primary", 3, "after_data")
            dec = run_decoupled(plan=ws.plan, source=ws.source, root=base / "d", fault=fault, concurrency=2)
            grp = run_grouped(plan=ws.plan, source=ws.source, root=base / "g", fault=fault, concurrency=2)
            self.assertEqual(dec.complete_after_resume, grp.complete_after_resume)

            dr = reconcile_plan(
                plan=ws.plan,
                source=ws.source,
                ledger_records=Ledger(base / "d").history(),
                primary_root=base / "d" / "primary",
                sidecar_root=base / "d" / "sidecar",
            )
            gr = reconcile_grouped_plan(
                plan=ws.plan,
                source=ws.source,
                ledger_records=Ledger(base / "g").history(),
                primary_root=base / "g" / "primary",
                sidecar_root=base / "g" / "sidecar",
            )
            self.assertTrue(dr.complete, dr.as_dict())
            self.assertTrue(gr.complete, gr.as_dict())
            self.assertEqual(dr.primary_rows, 32)
            self.assertEqual(dr.sidecar_rows, 8)
            self.assertEqual(gr.primary_rows, 32)
            self.assertEqual(gr.sidecar_rows, 8)


if __name__ == "__main__":
    unittest.main()
