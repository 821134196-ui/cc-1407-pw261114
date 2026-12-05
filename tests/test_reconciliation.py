"""Reconciliation must not be fooled by plausible-looking lies.

These tests corrupt the *sides* rather than the ledger, and check that the
verdict names the right defect:

* a sidecar row moved to the wrong segment (stale plan attribution);
* a sidecar row that the operator never produced (`raw` mismatch);
* primary output truncated (lost rows);
* a sidecar record duplicated (idempotency broken);
* an ack pointing outside the segment (linearithmic bookkeeping bug);
* a plan generation change with an old manifest present.
"""

import json
import unittest
from pathlib import Path

from tests.support import Workspace
from stagectl.model import (
    ISSUE_COUNT_MISMATCH,
    ISSUE_DANGLING_ACK,
    ISSUE_DUPLICATE_SIDECAR,
    ISSUE_MISSING_PRIMARY,
    ISSUE_ORPHAN_PRIMARY,
)


class CorruptionTests(unittest.TestCase):
    def setUp(self):
        self.ws = Workspace(n=20, segment_size=4, reject_every=5)
        self.ws.runner().run(concurrency=2)
        self.recon = self.ws.reconcile()
        self.assertTrue(self.recon.complete)

    def tearDown(self):
        self.ws.close()

    def _seg0_sidecar(self) -> Path:
        manifest = self.ws.ledger.latest_attempts(self.ws.plan.digest())[(0, 0)]
        return self.ws.sidecar / f"seg-0000-a0-{manifest.token}.jsonl"

    def _seg0_primary(self) -> Path:
        manifest = self.ws.ledger.latest_attempts(self.ws.plan.digest())[(0, 0)]
        return self.ws.primary / f"seg-0000-a0-{manifest.token}.out"

    def test_sidecar_row_moved_to_wrong_segment(self):
        path = self._seg0_sidecar()
        recs = [json.loads(line) for line in path.read_text().splitlines()]
        recs[0]["segment"] = 1
        recs[0]["record_id"] = f"1:{recs[0]['line_no']}"
        path.write_text("".join(json.dumps(r, sort_keys=True) + "\n" for r in recs))
        recon = self.ws.reconcile()
        v = recon.verdicts[0]
        self.assertIn(ISSUE_MISSING_PRIMARY, v.statuses)

    def test_sidecar_raw_text_does_not_match_source(self):
        path = self._seg0_sidecar()
        recs = [json.loads(line) for line in path.read_text().splitlines()]
        recs[0]["raw"] = "tampered"
        path.write_text("".join(json.dumps(r, sort_keys=True) + "\n" for r in recs))
        recon = self.ws.reconcile()
        self.assertIn(ISSUE_MISSING_PRIMARY, recon.verdicts[0].statuses)

    def test_primary_truncated(self):
        path = self._seg0_primary()
        lines = path.read_text().splitlines()
        path.write_text("\n".join(lines[:-1]) + "\n")
        recon = self.ws.reconcile()
        v = recon.verdicts[0]
        self.assertIn(ISSUE_COUNT_MISMATCH, v.statuses)

    def test_primary_claiming_rejected_rows(self):
        path = self._seg0_primary()
        sidecar_rec = json.loads(self._seg0_sidecar().read_text().splitlines()[0])
        with path.open("a") as handle:
            handle.write(json.dumps({"record_id": sidecar_rec["record_id"], "value": 0}) + "\n")
        recon = self.ws.reconcile()
        self.assertIn(ISSUE_ORPHAN_PRIMARY, recon.verdicts[0].statuses)

    def test_sidecar_record_duplicated(self):
        path = self._seg0_sidecar()
        text = path.read_text()
        path.write_text(text + text.splitlines()[0] + "\n")
        recon = self.ws.reconcile()
        self.assertIn(ISSUE_DUPLICATE_SIDECAR, recon.verdicts[0].statuses)
        self.assertIn(ISSUE_COUNT_MISMATCH, recon.verdicts[0].statuses)

    def test_ack_pointing_outside_segment(self):
        ack_path = Path(self.ws.ledger.latest_attempts(self.ws.plan.digest())[(0, 0)].paths["primary"]).parent
        token = self.ws.ledger.latest_attempts(self.ws.plan.digest())[(0, 0)].token
        marker = ack_path / f"seg-0000-a0-{token}.ack.json"
        ack = json.loads(marker.read_text())
        ack["committed_line"] = 99
        marker.write_text(json.dumps(ack))
        recon = self.ws.reconcile()
        self.assertIn(ISSUE_DANGLING_ACK, recon.verdicts[0].statuses)

    def test_plan_generation_change_is_flagged(self):
        from stagectl.plan import build_plan

        new_plan = build_plan(
            self.ws.source, operator="strict", segment_size=3, source_path=str(self.ws.src)
        )
        recon = self.ws.reconcile()
        self.assertTrue(recon.complete)
        from stagectl.reconcile import reconcile_plan

        stale = reconcile_plan(
            plan=new_plan,
            source=self.ws.source,
            ledger_records=self.ws.ledger.history(),
            primary_root=self.ws.primary,
            sidecar_root=self.ws.sidecar,
        )
        # All old manifests have the previous digest, so the new plan sees
        # no manifests at all and every segment is missing.
        self.assertFalse(stale.complete)
        for v in stale.verdicts:
            self.assertIn("MISSING_BOTH", v.statuses)


if __name__ == "__main__":
    unittest.main()
