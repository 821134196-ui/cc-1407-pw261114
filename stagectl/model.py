"""Core data model: segments, plan digest, manifests, acks and rejections."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

# Fields that describe *what* a segment computes.  Anything about *how* it
# runs (concurrency, scheduling order, runner id, retries) is deliberately
# outside the plan, so changing concurrency never changes the plan digest.
#
# ``source_digest`` is included: a plan over mutated bytes is a different
# generation even if its path and segment bounds look unchanged.
PLAN_FIELDS = (
    "version",
    "source",
    "source_digest",
    "operator",
    "segment_size",
    "segments",
    "segment_count",
)


def canonical_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def digest_of_plan(plan: dict[str, Any]) -> str:
    payload = {k: plan[k] for k in PLAN_FIELDS if k in plan}
    return hashlib.sha256(canonical_json(payload).encode()).hexdigest()


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


# ---------------------------------------------------------------------------
# Segments are half-open: [start_line, end_line) in absolute source lines.
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class Segment:
    index: int
    start_line: int
    end_line: int

    def as_dict(self) -> dict[str, Any]:
        return {"index": self.index, "start_line": self.start_line, "end_line": self.end_line}

    def contains(self, line_no: int) -> bool:
        return self.start_line <= line_no < self.end_line


@dataclass(frozen=True)
class Ack:
    """Per-sink durable acknowledgement of a slice of source lines."""

    sink: str
    committed_line: int  # last committed source line + 1 (half-open)
    token: str
    written: int

    def as_dict(self) -> dict[str, Any]:
        return {"sink": self.sink, "committed_line": self.committed_line, "token": self.token, "written": self.written}


@dataclass(frozen=True)
class Sidecar:
    path: str
    written: int
    status: str  # committed | staged | unreadable | absent
    error: str | None = None

    def is_committed(self) -> bool:
        return self.status == "committed"

    def as_dict(self) -> dict[str, Any]:
        d: dict[str, Any] = {"path": self.path, "written": self.written, "status": self.status}
        if self.error:
            d["error"] = self.error
        return d


@dataclass(frozen=True)
class Rejection:
    segment: int
    line_no: int
    raw: str
    reason: str
    origin: str = "op"

    @property
    def record_id(self) -> str:
        return f"{self.segment}:{self.line_no}"

    def as_dict(self) -> dict[str, Any]:
        return {
            "segment": self.segment,
            "line_no": self.line_no,
            "record_id": self.record_id,
            "raw": self.raw,
            "reason": self.reason,
            "origin": self.origin,
        }


@dataclass
class Manifest:
    """Per attempt, per segment: what was planned, run and acknowledged."""

    plan_digest: str
    segment: Segment
    attempt: int
    token: str
    runner: str
    started_at: str
    finished_at: str | None = None
    paths: dict[str, str] = field(default_factory=dict)
    ack_primary: Ack | None = None
    ack_sidecar: Ack | None = None
    # A resumed attempt may inherit one side from an earlier attempt instead
    # of executing it again.  The reference is explicit so reconciliation
    # follows the lineage instead of guessing at file names.
    carried_primary: dict[str, Any] | None = None
    carried_sidecar: dict[str, Any] | None = None
    claimed: dict[str, int] = field(default_factory=dict)
    rewritten: bool = False
    source_digest_ok: bool | None = None

    def side_committed(self, side: str) -> bool:
        return (self.ack_primary if side == "primary" else self.ack_sidecar) is not None

    def carries(self, side: str) -> dict[str, Any] | None:
        return self.carried_primary if side == "primary" else self.carried_sidecar

    def sides_committed(self) -> bool:
        return bool(self.ack_primary and self.ack_sidecar)

    def as_dict(self) -> dict[str, Any]:
        d: dict[str, Any] = {
            "plan_digest": self.plan_digest,
            "segment": self.segment.as_dict(),
            "attempt": self.attempt,
            "token": self.token,
            "runner": self.runner,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "paths": dict(self.paths),
            "claimed": dict(self.claimed),
            "rewritten": self.rewritten,
            "source_digest_ok": self.source_digest_ok,
        }
        if self.ack_primary:
            d["ack_primary"] = self.ack_primary.as_dict()
        if self.ack_sidecar:
            d["ack_sidecar"] = self.ack_sidecar.as_dict()
        if self.carried_primary:
            d["carried_primary"] = dict(self.carried_primary)
        if self.carried_sidecar:
            d["carried_sidecar"] = dict(self.carried_sidecar)
        return d


def manifest_from_dict(d: dict[str, Any]) -> Manifest:
    seg = Segment(**d["segment"])
    return Manifest(
        plan_digest=d["plan_digest"],
        segment=seg,
        attempt=d["attempt"],
        token=d["token"],
        runner=d.get("runner", "?"),
        started_at=d.get("started_at", ""),
        finished_at=d.get("finished_at"),
        paths=dict(d.get("paths", {})),
        ack_primary=Ack(**d["ack_primary"]) if d.get("ack_primary") else None,
        ack_sidecar=Ack(**d["ack_sidecar"]) if d.get("ack_sidecar") else None,
        claimed=dict(d.get("claimed", {})),
        rewritten=bool(d.get("rewritten", False)),
        source_digest_ok=d.get("source_digest_ok"),
        carried_primary=d.get("carried_primary"),
        carried_sidecar=d.get("carried_sidecar"),
    )


# Reconciliation issue codes.
ISSUE_PLAN_MISMATCH = "PLAN_MISMATCH"
ISSUE_MISSING_PRIMARY = "MISSING_PRIMARY"
ISSUE_MISSING_SIDECAR = "MISSING_SIDECAR"
ISSUE_LOST_PRIMARY = "LOST_PRIMARY"
ISSUE_LOST_SIDECAR = "LOST_SIDECAR"
ISSUE_DUPLICATE_PRIMARY = "DUPLICATE_PRIMARY"
ISSUE_DUPLICATE_SIDECAR = "DUPLICATE_SIDECAR"
ISSUE_ORPHAN_PRIMARY = "ORPHAN_PRIMARY"
ISSUE_COUNT_MISMATCH = "COUNT_MISMATCH"
ISSUE_DANGLING_ACK = "DANGLING_ACK"
ISSUE_UNREADABLE = "UNREADABLE_SIDECAR"
ISSUE_STAGED = "STAGED_DATA"
ISSUE_TORN = "TORN_RECORD"
ISSUE_SOURCE_DRIFT = "SOURCE_DRIFT"
ISSUE_MISSING_BOTH = "MISSING_BOTH"
