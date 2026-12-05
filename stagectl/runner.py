"""Execution: per-side durable acks, staged resume and safe cancellation.

Commit model
    Each segment executes both sinks independently and records the ack of
    *whichever* side succeeded, even when the other fails.  A segment counts
    as complete only when both sides hold durable acks.  Data is always
    attempt-staged (fresh attempt number, fresh token, attempt-scoped paths)
    and is only promoted into the canonical view by reconciliation, so a
    crash never leaves a half-written canonical record.

Resume
    ``Runner.run`` reads the ledger first and continues from the per-side
    acknowledgement frontier.  A side that already committed is *carried*:
    its attempt/token is recorded in the new manifest (``carried_primary`` /
    ``carried_sidecar``) and it is not executed again.  Only the missing half
    is recomputed, and the committed half is never rewritten.  Carrying is
    explicit in the ledger so reconciliation can follow the lineage.

Cancellation
    A cancel request is checked before each segment and before each side.
    Sides already in flight finish their durable commit or remain staged.
    Nothing is deleted on cancel, so a cancelled run is always safe to
    reconcile and resume.
"""

from __future__ import annotations

import secrets
import time
from dataclasses import dataclass, field
from pathlib import Path
from threading import Event, Lock, Thread
from typing import Any, Callable

from .model import Ack, Manifest, Segment, now_iso
from .operator import run_segment
from .plan import Plan
from .sinks import FaultSpec, PrimarySink, SidecarSink, SinkError
from .storage import Ledger, Source


def _token() -> str:
    return secrets.token_hex(5)


SIDES = ("primary", "sidecar")


@dataclass
class SegmentResult:
    segment: int
    attempt: int
    token: str
    primary_status: str = "absent"
    sidecar_status: str = "absent"
    primary_coord: dict[str, Any] | None = None
    sidecar_coord: dict[str, Any] | None = None
    carried: list[str] = field(default_factory=list)
    executed: list[str] = field(default_factory=list)
    error: str | None = None
    cancelled: bool = False
    duration_ms: int = 0

    @property
    def both_committed(self) -> bool:
        return self.primary_status == "committed" and self.sidecar_status == "committed"

    def as_dict(self) -> dict[str, Any]:
        return {
            "segment": self.segment,
            "attempt": self.attempt,
            "token": self.token,
            "both_committed": self.both_committed,
            "primary_status": self.primary_status,
            "sidecar_status": self.sidecar_status,
            "primary_coord": self.primary_coord,
            "sidecar_coord": self.sidecar_coord,
            "carried": list(self.carried),
            "executed": list(self.executed),
            "error": self.error,
            "cancelled": self.cancelled,
            "duration_ms": self.duration_ms,
        }


@dataclass
class RunReport:
    plan_digest: str
    concurrency: int
    segments: list[SegmentResult] = field(default_factory=list)
    cancelled: bool = False
    resumed: bool = False
    carried_before: int = 0
    complete_after: int = 0
    executed_sides: int = 0
    carried_sides: int = 0

    def as_dict(self) -> dict[str, Any]:
        return {
            "plan_digest": self.plan_digest,
            "concurrency": self.concurrency,
            "cancelled": self.cancelled,
            "resumed": self.resumed,
            "carried_before": self.carried_before,
            "complete_after": self.complete_after,
            "executed_sides": self.executed_sides,
            "carried_sides": self.carried_sides,
            "segments": [s.as_dict() for s in self.segments],
        }


class Runner:
    """Runs one plan against two sinks.

    ``concurrency`` is a pure execution knob: it changes scheduling, not the
    plan, the segment bounds, or the record ids.  Every downstream artefact
    must be identical for any concurrency degree.
    """

    def __init__(
        self,
        *,
        plan: Plan,
        source: Source,
        primary_root: Path,
        sidecar_root: Path,
        ledger: Ledger,
        runner_name: str = "local",
        fault: FaultSpec | None = None,
        fault_segments: list[int] | None = None,
        clock: Callable[[], float] = time.monotonic,
        side_delay: Callable[[str, int], None] | None = None,
    ) -> None:
        self.plan = plan
        self.source = source
        self.primary = PrimarySink(primary_root)
        self.sidecar = SidecarSink(sidecar_root)
        self.ledger = ledger
        self.runner_name = runner_name
        self.fault = fault
        self.fault_segments = set(fault_segments or [])
        self.clock = clock
        self.side_delay = side_delay or (lambda side, seg: None)
        self.cancel_event = Event()

    # -- cancellation --------------------------------------------------
    def request_cancel(self) -> None:
        self.cancel_event.set()

    def cancelled(self) -> bool:
        return self.cancel_event.is_set()

    # -- ledger queries ------------------------------------------------
    def frontier(self) -> dict[int, dict[str, dict[str, Any]]]:
        """Per segment and side: the latest durable ack and its origin.

        Only attempts belonging to the current plan generation count.  A
        commit made under an older plan is not resumable: its segment bounds
        may differ, so it must be reconciled, not carried.
        """
        latest = self.ledger.latest_attempts(self.plan.digest())
        frontier: dict[int, dict[str, dict[str, Any]]] = {}
        for (seg_idx, _attempt), manifest in sorted(latest.items(), key=lambda kv: kv[0][1]):
            slot = frontier.setdefault(seg_idx, {})
            for side in SIDES:
                origin = manifest.carries(side)
                ack = manifest.ack_primary if side == "primary" else manifest.ack_sidecar
                if ack is None:
                    continue
                # Follow carrying so the frontier always points at the
                # attempt that physically wrote the data.
                slot[side] = origin or {
                    "segment": manifest.segment.index,
                    "attempt": manifest.attempt,
                    "token": manifest.token,
                }
        return frontier

    def _next_attempt(self, segment: int) -> int:
        seen = [a for (s, a) in self.ledger.latest_attempts(self.plan.digest()).keys() if s == segment]
        return max(seen, default=-1) + 1

    # -- one segment ---------------------------------------------------
    def run_segment(self, seg: Segment, *, frontier: dict[str, dict[str, Any]] | None = None) -> SegmentResult:
        frontier = frontier if frontier is not None else self.frontier().get(seg.index, {})
        # Attempt numbers are drawn from the ledger.  Two Runner instances
        # sharing a ledger could pick the same number under a true race; the
        # random token still keeps their files apart, and reconciliation
        # counts physical commits per attempt/token rather than per number.
        attempt = self._next_attempt(seg.index)
        token = _token()
        result = SegmentResult(segment=seg.index, attempt=attempt, token=token)
        started = self.clock()

        manifest = Manifest(
            plan_digest=self.plan.digest(),
            segment=seg,
            attempt=attempt,
            token=token,
            runner=self.runner_name,
            started_at=now_iso(),
        )
        manifest.paths = {
            "primary": str(self.primary.segment_path(seg.index, attempt, token)),
            "sidecar": str(self.sidecar.segment_path(seg.index, attempt, token)),
        }
        self.ledger.append(manifest, event="started")

        lines = self.source.slice(seg.start_line, seg.end_line)
        primary_payload, sidecar_payload = run_segment(lines, seg.index, seg.start_line)
        manifest.claimed = {
            "primary": len([ln for ln in primary_payload.splitlines() if ln]),
            "sidecar": len([ln for ln in sidecar_payload.splitlines() if ln]),
        }

        seg_fault = (
            self.fault
            if self.fault and (self.fault.segment == "*" or self.fault.segment == seg.index)
            else None
        )

        for side in SIDES:
            if self.cancelled():
                result.cancelled = True
                self.ledger.append(manifest, event="cancelled")
                break
            origin = frontier.get(side)
            if origin is not None:
                # Carry the durable commit: no re-execution, no rewrite.  The
                # carried ack points at the token that physically holds the
                # data so the ledger keeps an auditable lineage.
                ack = Ack(sink=side, committed_line=seg.end_line, token=origin["token"], written=0)
                if side == "primary":
                    manifest.ack_primary = ack
                    manifest.carried_primary = dict(origin)
                    result.primary_status = "committed"
                    result.primary_coord = origin
                else:
                    manifest.ack_sidecar = ack
                    manifest.carried_sidecar = dict(origin)
                    result.sidecar_status = "committed"
                    result.sidecar_coord = origin
                result.carried.append(side)
                self.ledger.append(manifest, event=f"{side}_carried")
                continue

            self.side_delay(side, seg.index)
            sink = self.primary if side == "primary" else self.sidecar
            payload = primary_payload if side == "primary" else sidecar_payload
            result.executed.append(side)
            try:
                sink.commit(
                    segment=seg.index,
                    attempt=attempt,
                    token=token,
                    runner=self.runner_name,
                    payload=payload,
                    committed_line=seg.end_line,
                    fault=seg_fault,
                )
            except SinkError as exc:
                state = sink.inspect(seg.index, attempt, token)
                if side == "primary":
                    result.primary_status = state.status
                else:
                    result.sidecar_status = state.status
                result.error = f"{side}: {exc}"
                manifest.rewritten = state.status == "staged"
                self.ledger.append(manifest, event=f"{side}_failed")
                continue

            state = sink.inspect(seg.index, attempt, token)
            if state.status != "committed":
                # Data landed but the ack did not: leave it staged, claim
                # nothing.  A resume re-executes into a fresh attempt, so this
                # staged file is never promoted and never overwritten.
                if side == "primary":
                    result.primary_status = state.status
                else:
                    result.sidecar_status = state.status
                result.error = (result.error + "; " if result.error else "") + (
                    f"{side} data written but ack missing ({state.status})"
                )
                manifest.rewritten = True
                self.ledger.append(manifest, event=f"{side}_staged")
                continue

            ack = Ack(sink=side, committed_line=seg.end_line, token=token, written=state.written)
            if side == "primary":
                manifest.ack_primary = ack
                result.primary_status = "committed"
                result.primary_coord = {"segment": seg.index, "attempt": attempt, "token": token}
            else:
                manifest.ack_sidecar = ack
                result.sidecar_status = "committed"
                result.sidecar_coord = {"segment": seg.index, "attempt": attempt, "token": token}
            self.ledger.append(manifest, event=f"{side}_committed")

        manifest.finished_at = now_iso()
        self.ledger.append(manifest, event="finished")
        result.duration_ms = int((self.clock() - started) * 1000)
        return result

    # -- whole plan ----------------------------------------------------
    def run(
        self,
        *,
        concurrency: int = 1,
        segments: list[int] | None = None,
        restart: bool = False,
    ) -> RunReport:
        """Run the plan, resuming from the ack frontier unless ``restart``.

        ``restart=True`` deliberately ignores the frontier, modelling a
        duplicate task that a scheduler launched without noticing that the
        work was already done.  It still uses fresh attempts and tokens so
        the duplicate leaves evidence rather than silently overwriting.
        """
        if concurrency < 1:
            raise ValueError("concurrency must be >= 1")
        wanted = segments if segments is not None else [s.index for s in self.plan.segments]
        frontier = {} if restart else self.frontier()
        carried_before = sum(
            1 for s in self.plan.segments if s.index in wanted and len(frontier.get(s.index, {})) == 2
        )
        report = RunReport(
            plan_digest=self.plan.digest(),
            concurrency=concurrency,
            carried_before=carried_before,
            resumed=bool(frontier) and not restart,
        )

        lock = Lock()
        queue = [s for s in self.plan.segments if s.index in wanted]

        def worker() -> None:
            while True:
                if self.cancelled():
                    with lock:
                        report.cancelled = True
                    return
                with lock:
                    if not queue:
                        return
                    seg = queue.pop(0)
                    # Snapshot the frontier once per segment so two workers
                    # on the same segment cannot both see "missing".
                    seg_frontier = dict(frontier.get(seg.index, {}))
                res = self.run_segment(seg, frontier=seg_frontier)
                with lock:
                    report.segments.append(res)
                    report.executed_sides += len(res.executed)
                    report.carried_sides += len(res.carried)
                    if res.cancelled:
                        report.cancelled = True

        if concurrency == 1:
            worker()
        else:
            threads = [
                Thread(target=worker, name=f"w-{self.runner_name}-{i}")
                for i in range(min(concurrency, max(len(queue), 1)))
            ]
            for t in threads:
                t.start()
            for t in threads:
                t.join()

        report.segments.sort(key=lambda r: r.segment)
        report.complete_after = sum(
            1 for s in self.plan.segments if len(self.frontier().get(s.index, {})) == 2
        )
        return report
