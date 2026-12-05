"""A coupled/group-commit runner, kept as the cost baseline.

Semantics
    Both sides are written, but the segment only becomes durable when a
    single *group marker* is written.  There is one commit decision per
    segment; a failure on either side, or on the marker itself, discards the
    whole decision.  Data files may still be on disk, but they are staged and
    carry no authority.

Why it exists
    This is the "bind both outputs into one batch commit" strategy.  It is
    simpler to reason about, but every retry re-executes *both* halves even
    when one half is intact, and neither output becomes visible until both
    are ready.  The decoupled runner (`stagectl.runner`) instead lands
    whichever half is durable and reconciles the rest.  ``stagectl.bench``
    prices the difference.
"""

from __future__ import annotations

import secrets
import time
from dataclasses import dataclass, field
from pathlib import Path
from threading import Event, Lock, Thread
from typing import Any, Callable

from .model import Manifest, Segment, now_iso
from .operator import run_segment
from .plan import Plan
from .sinks import FaultSpec, PrimarySink, SidecarSink, SinkError
from .storage import Ledger, Source

GROUP_EVENT = "group_committed"


def _token() -> str:
    return secrets.token_hex(5)


@dataclass
class GroupResult:
    segment: int
    attempt: int
    executed_sides: int = 0
    committed: bool = False
    error: str | None = None
    duration_ms: int = 0

    def as_dict(self) -> dict[str, Any]:
        return {
            "segment": self.segment,
            "attempt": self.attempt,
            "executed_sides": self.executed_sides,
            "committed": self.committed,
            "error": self.error,
            "duration_ms": self.duration_ms,
        }


@dataclass
class BatchRunReport:
    plan_digest: str
    concurrency: int
    groups: list[GroupResult] = field(default_factory=list)
    executed_sides: int = 0
    complete_after: int = 0
    cancelled: bool = False

    def as_dict(self) -> dict[str, Any]:
        return {
            "plan_digest": self.plan_digest,
            "concurrency": self.concurrency,
            "executed_sides": self.executed_sides,
            "complete_after": self.complete_after,
            "cancelled": self.cancelled,
            "groups": [g.as_dict() for g in self.groups],
        }


class BatchRunner:
    """Runs one plan with a single all-or-nothing group commit per segment."""

    def __init__(
        self,
        *,
        plan: Plan,
        source: Source,
        primary_root: Path,
        sidecar_root: Path,
        ledger: Ledger,
        runner_name: str = "batch",
        fault: FaultSpec | None = None,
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
        self.clock = clock
        self.side_delay = side_delay or (lambda side, seg: None)
        self.cancel_event = Event()

    def request_cancel(self) -> None:
        self.cancel_event.set()

    def cancelled(self) -> bool:
        return self.cancel_event.is_set()

    def group_frontier(self) -> set[int]:
        done: set[int] = set()
        for rec in self.ledger.history():
            if rec.get("plan_digest") != self.plan.digest():
                continue
            if rec.get("event") == GROUP_EVENT:
                done.add(rec["segment"]["index"])
        return done

    def _next_attempt(self, segment: int) -> int:
        seen = [
            r["attempt"]
            for r in self.ledger.history()
            if r.get("plan_digest") == self.plan.digest() and r["segment"]["index"] == segment
        ]
        return max(seen, default=-1) + 1

    def _seg_fault(self, seg: Segment) -> FaultSpec | None:
        if not self.fault:
            return None
        if self.fault.segment in ("*", seg.index):
            return self.fault
        return None

    def run_segment(self, seg: Segment, *, done: bool) -> GroupResult:
        if done:
            return GroupResult(segment=seg.index, attempt=-1, committed=True)

        attempt = self._next_attempt(seg.index)
        token = _token()
        result = GroupResult(segment=seg.index, attempt=attempt)
        started = self.clock()
        manifest = Manifest(
            plan_digest=self.plan.digest(),
            segment=seg,
            attempt=attempt,
            token=token,
            runner=self.runner_name,
            started_at=now_iso(),
            paths={
                "primary": str(self.primary.segment_path(seg.index, attempt, token)),
                "sidecar": str(self.sidecar.segment_path(seg.index, attempt, token)),
                "group": str(self.primary.group_path(seg.index, attempt, token)),
            },
        )
        self.ledger.append(manifest, event="started")

        lines = self.source.slice(seg.start_line, seg.end_line)
        primary_payload, sidecar_payload = run_segment(lines, seg.index, seg.start_line)
        manifest.claimed = {
            "primary": len([ln for ln in primary_payload.splitlines() if ln]),
            "sidecar": len([ln for ln in sidecar_payload.splitlines() if ln]),
        }
        seg_fault = self._seg_fault(seg)

        def fail(note: str) -> GroupResult:
            result.error = note
            manifest.finished_at = now_iso()
            self.ledger.append(manifest, event="finished")
            result.duration_ms = int((self.clock() - started) * 1000)
            return result

        # Phase 1: land both data files, no acknowledgement yet.
        for side in ("primary", "sidecar"):
            if self.cancelled():
                return fail("cancelled before group commit")
            sink = self.primary if side == "primary" else self.sidecar
            payload = primary_payload if side == "primary" else sidecar_payload
            result.executed_sides += 1
            self.side_delay(side, seg.index)
            try:
                sink.prepare_data(
                    segment=seg.index, attempt=attempt, token=token, payload=payload, fault=seg_fault
                )
            except SinkError as exc:
                self.ledger.append(manifest, event=f"{side}_failed")
                return fail(f"{side}: {exc}")

        # Phase 2: the single commit decision.  The group marker names both
        # sides by attempt/token, and only then do they count as durable.
        if seg_fault and seg_fault.sink == "group" and seg_fault.phase == "before_data":
            self.ledger.append(manifest, event="group_failed")
            return fail("group: injected fault before group marker")
        state_p = self.primary.inspect(seg.index, attempt, token)
        state_s = self.sidecar.inspect(seg.index, attempt, token)
        if state_p.status == "absent" or state_s.status == "absent":
            self.ledger.append(manifest, event="group_failed")
            return fail("group: a side left no data behind")
        if state_p.status == "unreadable" or state_s.status == "unreadable":
            self.ledger.append(manifest, event="group_failed")
            return fail("group: data is unreadable (torn sidecar)")
        group_marker = {
            "segment": seg.index,
            "attempt": attempt,
            "token": token,
            "committed_line": seg.end_line,
            "written": {"primary": state_p.written, "sidecar": state_s.written},
        }
        try:
            self.primary.write_group(
                segment=seg.index, attempt=attempt, token=token, marker=group_marker
            )
        except OSError as exc:
            self.ledger.append(manifest, event="group_failed")
            return fail(f"group: {exc}")
        if seg_fault and seg_fault.sink == "group" and seg_fault.phase == "after_data":
            self.ledger.append(manifest, event="group_failed")
            return fail("group: injected fault after group marker")

        result.committed = True
        manifest.finished_at = now_iso()
        self.ledger.append(manifest, event=GROUP_EVENT)
        self.ledger.append(manifest, event="finished")
        result.duration_ms = int((self.clock() - started) * 1000)
        return result

    def run(self, *, concurrency: int = 1, segments: list[int] | None = None) -> BatchRunReport:
        if concurrency < 1:
            raise ValueError("concurrency must be >= 1")
        wanted = segments if segments is not None else [s.index for s in self.plan.segments]
        done = self.group_frontier()
        report = BatchRunReport(plan_digest=self.plan.digest(), concurrency=concurrency)
        queue = [s for s in self.plan.segments if s.index in wanted]
        lock = Lock()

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
                    is_done = seg.index in done
                res = self.run_segment(seg, done=is_done)
                with lock:
                    report.groups.append(res)
                    report.executed_sides += res.executed_sides
                    if res.error and "cancelled" in res.error:
                        report.cancelled = True

        if concurrency == 1:
            worker()
        else:
            threads = [
                Thread(target=worker, name=f"b-{self.runner_name}-{i}")
                for i in range(min(concurrency, max(len(queue), 1)))
            ]
            for t in threads:
                t.start()
            for t in threads:
                t.join()

        report.groups.sort(key=lambda g: g.segment)
        report.complete_after = len(self.group_frontier())
        return report
