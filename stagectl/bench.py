"""Price the two commit strategies on the same plan and fault pattern.

The two strategies produce the same records; the difference is what a retry
costs and what is visible to a reader mid-run.

Metrics
    executed_sides       -- operator executions (each side = one full operator
                            pass in this model), the dominant unit of work;
    resume_executed      -- sides the recovery pass had to execute;
    stranded_readable    -- sides whose data file is intact on disk at the
                            faulted segment but carries no durability (staged,
                            torn aside): work that a different commit order
                            could have kept;
    fsyncs               -- durability barriers (one per data write, one per
                            ack/marker write);
    visible_in_failed    -- halves a reader can see in the faulted segment
                            immediately after the first pass;
    reconcile_issues     -- issues raised by the shared reconciliation pass.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .batch import BatchRunner
from .plan import Plan
from .reconcile import reconcile_grouped_plan, reconcile_plan
from .runner import Runner
from .sinks import FaultSpec
from .storage import Ledger, Source


@dataclass
class Cost:
    strategy: str
    first_pass_executed: int = 0
    resume_executed: int = 0
    stranded_readable: int = 0
    fsyncs: int = 0
    complete_after_resume: int = 0
    segments: int = 0
    reconcile_issues: list[str] = field(default_factory=list)
    visible_in_failed: int = 0
    notes: list[str] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        return {
            "strategy": self.strategy,
            "first_pass_executed": self.first_pass_executed,
            "resume_executed": self.resume_executed,
            "stranded_readable": self.stranded_readable,
            "fsyncs": self.fsyncs,
            "segments": self.segments,
            "complete_after_resume": self.complete_after_resume,
            "reconcile_issues": sorted(self.reconcile_issues),
            "visible_in_failed": self.visible_in_failed,
            "notes": self.notes,
        }


def _issue_codes(report) -> list[str]:
    codes = set()
    for verdict in report.verdicts:
        codes.update(verdict.statuses)
    return sorted(codes)


def _faulted_segment_ids(plan: Plan, fault: FaultSpec | None) -> set[int]:
    if fault is None:
        return set()
    if fault.segment == "*":
        return {s.index for s in plan.segments}
    return {int(fault.segment)}


def _visible_in_failed(report, faulted: set[int]) -> int:
    if not faulted:
        return 0
    return sum(
        1
        for v in report.verdicts
        if v.segment in faulted
        for committed in (v.primary_committed, v.sidecar_committed)
        if committed
    )


def _stranded_readable(report, faulted: set[int]) -> int:
    """Sides with intact, complete data but no durability claim."""
    if not faulted:
        return 0
    count = 0
    for v in report.verdicts:
        if v.segment not in faulted:
            continue
        if v.primary_rows and not v.primary_committed:
            count += 1
        if v.sidecar_rows and not v.sidecar_committed:
            count += 1
    return count


def run_decoupled(
    *,
    plan: Plan,
    source: Source,
    root: Path,
    fault: FaultSpec | None,
    concurrency: int = 1,
) -> Cost:
    """First pass with a fault, then a resume that carries the durable half."""
    primary = root / "primary"
    sidecar = root / "sidecar"
    ledger = Ledger(root)

    first_runner = Runner(
        plan=plan,
        source=source,
        primary_root=primary,
        sidecar_root=sidecar,
        ledger=ledger,
        runner_name="decoupled",
        fault=fault,
    )
    first = first_runner.run(concurrency=concurrency)
    fsyncs_after_first = first.executed_sides * 2  # data fsync + ack fsync
    recon_first = reconcile_plan(
        plan=plan,
        source=source,
        ledger_records=ledger.history(),
        primary_root=primary,
        sidecar_root=sidecar,
    )
    faulted = _faulted_segment_ids(plan, fault)
    visible = _visible_in_failed(recon_first, faulted)
    stranded = _stranded_readable(recon_first, faulted)

    resume = Runner(
        plan=plan,
        source=source,
        primary_root=primary,
        sidecar_root=sidecar,
        ledger=ledger,
        runner_name="decoupled",
    ).run(concurrency=concurrency)
    recon_final = reconcile_plan(
        plan=plan,
        source=source,
        ledger_records=ledger.history(),
        primary_root=primary,
        sidecar_root=sidecar,
    )
    return Cost(
        strategy="decoupled + reconcile",
        first_pass_executed=first.executed_sides,
        resume_executed=resume.executed_sides,
        stranded_readable=stranded,
        fsyncs=fsyncs_after_first + resume.executed_sides * 2,
        complete_after_resume=recon_final.segments_complete,
        segments=len(plan.segments),
        reconcile_issues=_issue_codes(recon_first),
        visible_in_failed=visible,
        notes=[
            "each side lands and is acked on its own",
            "resume carries committed halves; only missing sides re-execute",
            f"first pass concerns: {[r.error for r in first.segments if r.error] or 'none'}",
        ],
    )


def run_grouped(
    *,
    plan: Plan,
    source: Source,
    root: Path,
    fault: FaultSpec | None,
    concurrency: int = 1,
) -> Cost:
    """First pass with a fault, then a retry that re-executes whole segments."""
    primary = root / "primary"
    sidecar = root / "sidecar"
    ledger = Ledger(root)

    first_runner = BatchRunner(
        plan=plan,
        source=source,
        primary_root=primary,
        sidecar_root=sidecar,
        ledger=ledger,
        runner_name="grouped",
        fault=fault,
    )
    first = first_runner.run(concurrency=concurrency)
    recon_first = reconcile_grouped_plan(
        plan=plan,
        source=source,
        ledger_records=ledger.history(),
        primary_root=primary,
        sidecar_root=sidecar,
    )
    faulted = _faulted_segment_ids(plan, fault)
    visible = _visible_in_failed(recon_first, faulted)
    stranded = _stranded_readable(recon_first, faulted)
    first_fsyncs = first.executed_sides * 2 + first.complete_after

    retry = BatchRunner(
        plan=plan,
        source=source,
        primary_root=primary,
        sidecar_root=sidecar,
        ledger=ledger,
        runner_name="grouped",
    ).run(concurrency=concurrency)
    recon_final = reconcile_grouped_plan(
        plan=plan,
        source=source,
        ledger_records=ledger.history(),
        primary_root=primary,
        sidecar_root=sidecar,
    )
    return Cost(
        strategy="grouped commit",
        first_pass_executed=first.executed_sides,
        resume_executed=retry.executed_sides,
        stranded_readable=stranded,
        fsyncs=first_fsyncs + retry.executed_sides * 2 + retry.complete_after,
        complete_after_resume=recon_final.segments_complete,
        segments=len(plan.segments),
        reconcile_issues=_issue_codes(recon_first),
        visible_in_failed=visible,
        notes=[
            "one durable decision per segment; a failed group replays both sides",
            "no half is visible until both are ready",
            f"first pass concerns: {[g.error for g in first.groups if g.error] or 'none'}",
        ],
    )


def compare(
    *,
    plan: Plan,
    source: Source,
    root: Path,
    fault: FaultSpec | None,
    concurrency: int = 1,
) -> dict[str, Any]:
    costs = [
        run_decoupled(plan=plan, source=source, root=root / "decoupled", fault=fault, concurrency=concurrency),
        run_grouped(plan=plan, source=source, root=root / "grouped", fault=fault, concurrency=concurrency),
    ]
    return {
        "fault": None if fault is None else {"sink": fault.sink, "segment": fault.segment, "phase": fault.phase},
        "concurrency": concurrency,
        "costs": [c.as_dict() for c in costs],
    }


def main() -> None:  # pragma: no cover - CLI convenience
    import argparse
    import sys
    import tempfile

    parser = argparse.ArgumentParser(description="Compare decoupled vs grouped commit cost.")
    parser.add_argument("source", nargs="?", help="JSONL source path")
    parser.add_argument("--segment-size", type=int, default=4)
    parser.add_argument("--fault-sink", default="sidecar")
    parser.add_argument("--fault-segment", default="0")
    parser.add_argument("--fault-phase", default="after_data")
    parser.add_argument("--concurrency", type=int, default=1)
    args = parser.parse_args()

    from .plan import build_plan
    from .storage import Source

    if args.source:
        source = Source(Path(args.source))
        plan = build_plan(source, operator="strict", segment_size=args.segment_size)
        root = Path(tempfile.mkdtemp(prefix="stagectl-compare-"))
        seg = int(args.fault_segment) if args.fault_segment.isdigit() else "*"
        out = compare(
            plan=plan,
            source=source,
            root=root,
            fault=FaultSpec(args.fault_sink, seg, args.fault_phase),
            concurrency=args.concurrency,
        )
        print(json.dumps(out, indent=2))
        return
    parser.print_help(sys.stderr)
    raise SystemExit(2)
