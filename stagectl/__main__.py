"""Command-line entry point.

    python -m stagectl run   SOURCE --workdir DIR [--segment-size N] [--concurrency N]
                             [--fault SINK:SEGMENT:PHASE] [--strategy decoupled|grouped]
                             [--cancel-after SEGMENT]
    python -m stagectl reconcile SOURCE --workdir DIR [--segment-size N] [--strategy ...]
    python -m stagectl resume SOURCE --workdir DIR ...
    python -m stagectl compare SOURCE --segment-size N [--fault ...] [--concurrency N]

Exit codes: 0 clean/complete, 1 incomplete or dirty, 2 usage error.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from .batch import BatchRunner
from .bench import compare
from .plan import build_plan
from .reconcile import reconcile_grouped_plan, reconcile_plan
from .runner import Runner
from .sinks import FaultSpec
from .storage import Ledger, Source


def _fault(spec: str | None) -> FaultSpec | None:
    if not spec:
        return None
    parts = spec.split(":")
    if len(parts) != 3:
        raise SystemExit("fault must be SINK:SEGMENT:PHASE, e.g. sidecar:2:after_data")
    sink, segment, phase = parts
    if sink not in ("primary", "sidecar", "group"):
        raise SystemExit(f"unknown fault sink {sink!r}")
    seg: int | str = "*" if segment == "*" else int(segment)
    return FaultSpec(sink, seg, phase)


def _plan(args, source: Source):
    return build_plan(
        source,
        operator="strict",
        segment_size=args.segment_size,
        source_path=str(args.source),
    )


def _recon(args, plan, source, ledger: Ledger):
    if args.strategy == "grouped":
        return reconcile_grouped_plan(
            plan=plan,
            source=source,
            ledger_records=ledger.history(),
            primary_root=args.workdir / "primary",
            sidecar_root=args.workdir / "sidecar",
        )
    return reconcile_plan(
        plan=plan,
        source=source,
        ledger_records=ledger.history(),
        primary_root=args.workdir / "primary",
        sidecar_root=args.workdir / "sidecar",
    )


def _runner(args, plan, source, ledger, fault):
    common = dict(
        plan=plan,
        source=source,
        primary_root=args.workdir / "primary",
        sidecar_root=args.workdir / "sidecar",
        ledger=ledger,
        runner_name=args.strategy,
        fault=fault,
    )
    return BatchRunner(**common) if args.strategy == "grouped" else Runner(**common)


def cmd_run(args) -> int:
    source = Source(args.source)
    plan = _plan(args, source)
    ledger = Ledger(args.workdir)
    runner = _runner(args, plan, source, ledger, _fault(args.fault))
    if args.cancel_after is not None:
        target = args.cancel_after

        def delay(side, seg):
            if seg == target and side == "sidecar":
                runner.request_cancel()

        runner.side_delay = delay
    report = runner.run(concurrency=args.concurrency, restart=getattr(args, "restart", False))
    recon = _recon(args, plan, source, ledger)
    out = {"run": report.as_dict(), "reconcile": recon.as_dict()}
    print(json.dumps(out, indent=2))
    return 0 if recon.complete else 1


def cmd_reconcile(args) -> int:
    source = Source(args.source)
    plan = _plan(args, source)
    ledger = Ledger(args.workdir)
    recon = _recon(args, plan, source, ledger)
    print(json.dumps(recon.as_dict(), indent=2))
    return 0 if recon.complete else 1


def cmd_resume(args) -> int:
    args.restart = False
    return cmd_run(args)


def cmd_compare(args) -> int:
    import tempfile

    source = Source(args.source)
    plan = _plan(args, source)
    seg: int | str = "*" if args.fault_segment == "*" else int(args.fault_segment)
    fault = FaultSpec(args.fault_sink, seg, args.fault_phase) if args.fault_sink else None
    out = compare(
        plan=plan,
        source=source,
        root=Path(tempfile.mkdtemp(prefix="stagectl-compare-")),
        fault=fault,
        concurrency=args.concurrency,
    )
    print(json.dumps(out, indent=2))
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="stagectl", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    def common(p: argparse.ArgumentParser) -> None:
        p.add_argument("source", type=Path, help="JSONL source")
        p.add_argument("--workdir", type=Path, default=Path("."), help="where sinks + ledger live")
        p.add_argument("--segment-size", type=int, default=4)
        p.add_argument("--strategy", choices=("decoupled", "grouped"), default="decoupled")

    run_p = sub.add_parser("run", help="run the plan, then reconcile")
    common(run_p)
    run_p.add_argument("--concurrency", type=int, default=1)
    run_p.add_argument("--fault", default=None, help="SINK:SEGMENT:PHASE (sink: primary|sidecar|group)")
    run_p.add_argument("--cancel-after", type=int, default=None, help="cancel after this segment's sidecar")
    run_p.add_argument("--restart", action="store_true", help="ignore the frontier (duplicate task)")
    run_p.set_defaults(func=cmd_run)

    res_p = sub.add_parser("resume", help="resume from per-side acks, then reconcile")
    common(res_p)
    res_p.add_argument("--concurrency", type=int, default=1)
    res_p.add_argument("--fault", default=None)
    res_p.add_argument("--cancel-after", type=int, default=None)
    res_p.set_defaults(func=cmd_resume)

    rec_p = sub.add_parser("reconcile", help="reconcile only")
    common(rec_p)
    rec_p.set_defaults(func=cmd_reconcile)

    cmp_p = sub.add_parser("compare", help="price decoupled vs grouped commit")
    cmp_p.add_argument("source", type=Path)
    cmp_p.add_argument("--segment-size", type=int, default=4)
    cmp_p.add_argument("--concurrency", type=int, default=1)
    cmp_p.add_argument("--fault-sink", default=None)
    cmp_p.add_argument("--fault-segment", default="0")
    cmp_p.add_argument("--fault-phase", default="after_data")
    cmp_p.set_defaults(func=cmd_compare)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
