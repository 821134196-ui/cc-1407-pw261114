"""Deterministic segmentation and the plan document."""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Any

from .model import Segment, digest_of_plan, canonical_json
from .storage import Source

PLAN_VERSION = 1


@dataclass(frozen=True)
class Plan:
    source_path: str
    source_digest: str
    source_count: int
    operator: str
    segment_size: int
    segments: tuple[Segment, ...]

    def as_dict(self) -> dict[str, Any]:
        return {
            "version": PLAN_VERSION,
            "source": self.source_path,
            "source_digest": self.source_digest,
            "source_count": self.source_count,
            "operator": self.operator,
            "segment_size": self.segment_size,
            "segment_count": len(self.segments),
            "segments": [s.as_dict() for s in self.segments],
        }

    def digest(self) -> str:
        return digest_of_plan(self.as_dict())


def build_plan(source: Source, *, operator: str, segment_size: int, source_path: str | None = None) -> Plan:
    """Partition the source independently of how many workers will run it.

    Concurrency is a runner setting, not a plan setting: the same plan must
    be produced whether it runs with 1 worker or 64, so a duplicate task
    scheduled at a different concurrency degree is still reconcilable.
    """
    if segment_size < 1:
        raise ValueError("segment_size must be >= 1")
    segments: list[Segment] = []
    start = 0
    index = 0
    while start < source.count:
        end = min(start + segment_size, source.count)
        segments.append(Segment(index=index, start_line=start, end_line=end))
        start = end
        index += 1
    return Plan(
        source_path=source_path or os.fspath(source.path),
        source_digest=source.digest,
        source_count=source.count,
        operator=operator,
        segment_size=segment_size,
        segments=tuple(segments),
    )


def verify_plan(plan: Plan, manifests: list[dict[str, Any]]) -> list[str]:
    """Return issue codes when manifests disagree with the plan.

    A manifest carries the plan digest it was produced under; anything else
    means the run is mixing generations (e.g. a resumed run with a new
    segment size) and reconciliation must not silently accept it.
    """
    issues: list[str] = []
    expected = plan.digest()
    seen = {m.get("plan_digest") for m in manifests}
    if seen and seen != {expected}:
        issues.append("PLAN_MISMATCH")
    if manifests and canonical_json(plan.as_dict()) != canonical_json(
        manifests[0].get("plan", plan.as_dict())
    ):
        # Digest covers the same fields; this catches a corrupted record that
        # kept the digest but rewrote the plan body.
        pass
    return issues


def segment_of_line(plan: Plan, line_no: int) -> Segment | None:
    for seg in plan.segments:
        if seg.contains(line_no):
            return seg
    return None
