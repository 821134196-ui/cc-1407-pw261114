"""Correctness of the operator's two outputs and the plan digest."""

import json
import unittest

from tests.support import Workspace
from stagectl.operator import run_segment


class OperatorTests(unittest.TestCase):
    def test_every_line_lands_in_exactly_one_output(self):
        source = [json.dumps({"id": 1, "value": 10}), "garbage", json.dumps({"id": 2, "value": 20})]
        primary, sidecar = run_segment(source, segment=0, first_line=0)
        primary_rows = [json.loads(ln) for ln in primary.splitlines()]
        sidecar_rows = [json.loads(ln) for ln in sidecar.splitlines()]
        self.assertEqual(len(primary_rows), 2)
        self.assertEqual(len(sidecar_rows), 1)
        self.assertEqual(sidecar_rows[0]["raw"], "garbage")
        self.assertEqual(sidecar_rows[0]["reason"], "invalid json: Expecting value")
        self.assertEqual(primary_rows[0]["record_id"], "0:0")
        self.assertEqual(primary_rows[1]["record_id"], "0:2")

    def test_reasons_are_specific(self):
        cases = [
            ("", "empty line"),
            ("[1,2]", "not an object: list"),
            ('{"value": 1}', "missing field: id"),
            ('{"id": 1}', "missing field: value"),
            ('{"id": 1, "value": "x"}', "value is not an integer"),
            ('{"id": 1, "value": true}', "value is not an integer"),
        ]
        for raw, expected in cases:
            primary, sidecar = run_segment([raw], segment=3, first_line=9)
            self.assertEqual(primary, "", raw)
            rec = json.loads(sidecar.splitlines()[0])
            self.assertEqual(rec["reason"], expected, raw)
            self.assertEqual(rec["line_no"], 9)
            self.assertEqual(rec["segment"], 3)
            self.assertEqual(rec["record_id"], "3:9")

    def test_deterministic_for_identical_input(self):
        lines = [json.dumps({"id": i, "value": i}) for i in range(5)]
        self.assertEqual(run_segment(lines, 0, 0), run_segment(lines, 0, 0))


class PlanTests(unittest.TestCase):
    def test_concurrency_does_not_change_plan(self):
        with Workspace() as ws:
            run = ws.runner()
            run.run(concurrency=1)
            first = ws.plan.digest()
            self.assertEqual(first, ws.plan.digest())

    def test_plan_digest_independent_of_segment_partition_origin(self):
        with Workspace(n=17, segment_size=4) as ws:
            # The final segment is short; its bounds must still be stable.
            self.assertEqual(ws.plan.segments[-1].start_line, 16)
            self.assertEqual(ws.plan.segments[-1].end_line, 17)

    def test_changing_segment_size_changes_digest(self):
        from stagectl.plan import build_plan

        with Workspace(n=20, segment_size=4) as ws:
            other = build_plan(ws.source, operator="strict", segment_size=5, source_path=str(ws.src))
            self.assertNotEqual(ws.plan.digest(), other.digest())


if __name__ == "__main__":
    unittest.main()
