"""Segment reconciliation and run-level lineage resolution.

Answers, for every segment, whether the two sinks tell the same story.  It
reads *facts from disk* rather than the ledger's claims, so a manifest that
says "committed" while the data is missing, staged or torn is caught.

Per segment it checks:

1. generation   -- manifest digest matches the current plan;
2. durability   -- each side is absent / staged / committed / unreadable;
3. ack bounds   -- ack line is an int inside the segment;
4. totals       -- primary rows == lines - rejected, sidecar rows == rejected;
5. origin       -- every rejected row points at a line the operator really
                   rejects and that this segment owns under this plan;
6. disjointness -- rejected record ids never appear in the primary output;
7. duplicates   -- record ids unique within a physical commit, and no more
                   than one *physical* commit per side per segment.

Carried sides are followed: a resume manifest references the attempt/token
that physically wrote a side, and reconciliation observes that origin instead
of trusting a copy.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable

from .model import (
    ISSUE_COUNT_MISMATCH,
    ISSUE_DANGLING_ACK,
    ISSUE_DUPLICATE_PRIMARY,
    ISSUE_DUPLICATE_SIDECAR,
    ISSUE_LOST_PRIMARY,
    ISSUE_LOST_SIDECAR,
    ISSUE_MISSING_BOTH,
    ISSUE_MISSING_PRIMARY,
    ISSUE_ORPHAN_PRIMARY,
    ISSUE_PLAN_MISMATCH,
    ISSUE_STAGED,
    ISSUE_TORN,
    ISSUE_UNREADABLE,
    Ack,
    Manifest,
    Segment,
)
from .operator import run_segment
from .plan import Plan
from .sinks import PrimarySink, SidecarSink
from .storage import Source


SIDES = ("primary", "sidecar")


@dataclass(frozen=True)
class Coord:
    segment: int
    attempt: int
    token: str

    def as_dict(self) -> dict[str, Any]:
        return {"segment": self.segment, "attempt": self.attempt, "token": self.token}


@dataclass
class Observation:
    side: str
    coord: Coord
    path: str
    exists: bool
    committed: bool
    status: str
    written: int
    error: str | None
    ack_line: int | None
    rows: int = 0
    record_ids: list[str] = field(default_factory=list)
    records: list[dict[str, Any]] = field(default_factory=list)


@dataclass
class SegmentVerdict:
    segment: int
    attempt: int
    statuses: list[str] = field(default_factory=list)
    primary_rows: int = 0
    sidecar_rows: int = 0
    rejected_rows: int = 0
    primary_committed: bool = False
    sidecar_committed: bool = False
    primary_coord: Coord | None = None
    sidecar_coord: Coord | None = None
    notes: list[str] = field(default_factory=list)

    @property
    def clean(self) -> bool:
        return not self.statuses

    @property
    def complete(self) -> bool:
        return self.primary_committed and self.sidecar_committed and self.clean

    def add(self, code: str, note: str | None = None) -> None:
        if code and code not in self.statuses:
            self.statuses.append(code)
        if note and len(self.notes) < 8:
            self.notes.append(note)

    def as_dict(self) -> dict[str, Any]:
        return {
            "segment": self.segment,
            "attempt": self.attempt,
            "status": "clean" if self.clean else "dirty",
            "complete": self.complete,
            "issues": list(self.statuses),
            "primary_rows": self.primary_rows,
            "sidecar_rows": self.sidecar_rows,
            "rejected_rows": self.rejected_rows,
            "primary_committed": self.primary_committed,
            "sidecar_committed": self.sidecar_committed,
            "primary_coord": self.primary_coord.as_dict() if self.primary_coord else None,
            "sidecar_coord": self.sidecar_coord.as_dict() if self.sidecar_coord else None,
            "notes": list(self.notes),
        }


# ---------------------------------------------------------------------------
# Observation
# ---------------------------------------------------------------------------

def observe_primary(root: Path, coord: Coord, group: dict | None = None) -> Observation:
    """Observe the primary side.

    ``group`` is the group marker of a coupled runner, or a sentinel ``{}``
    when the caller wants group-mode semantics without a marker.  In group
    mode only the shared marker confers durability.
    """
    sink = PrimarySink(root)
    if group is not None:
        data_path = sink.segment_path(coord.segment, coord.attempt, coord.token)
        rows = 0
        ids: list[str] = []
        if data_path.exists():
            text = data_path.read_text(encoding="utf-8")
            for line in text.splitlines():
                if not line.strip():
                    continue
                rows += 1
                try:
                    ids.append(json.loads(line).get("record_id", "?"))
                except json.JSONDecodeError:
                    ids.append("?")
        exists = data_path.exists()
        committed = bool(group)
        return Observation(
            side="primary",
            coord=coord,
            path=str(data_path),
            exists=exists,
            committed=committed,
            status="committed" if committed else ("staged" if exists else "absent"),
            written=(group or {}).get("written", {}).get("primary", 0),
            error=None,
            ack_line=(group or {}).get("committed_line"),
            rows=rows,
            record_ids=ids,
        )
    info = sink.inspect(coord.segment, coord.attempt, coord.token)
    rows = 0
    ids: list[str] = []
    if info.status in ("staged", "committed"):
        text = Path(info.path).read_text(encoding="utf-8")
        for line in text.splitlines():
            if not line.strip():
                continue
            rows += 1
            try:
                ids.append(json.loads(line).get("record_id", "?"))
            except json.JSONDecodeError:
                ids.append("?")
    ack = sink.read_ack(coord.segment, coord.attempt, coord.token)
    return Observation(
        side="primary",
        coord=coord,
        path=info.path,
        exists=info.status != "absent",
        committed=info.status == "committed",
        status=info.status,
        written=info.written,
        error=info.error,
        ack_line=(ack or {}).get("committed_line"),
        rows=rows,
        record_ids=ids,
    )


def observe_sidecar(root: Path, coord: Coord, group: dict | None = None) -> Observation:
    """Observe the sidecar side; in group mode only the shared marker confers durability."""
    sink = SidecarSink(root)
    if group is not None:
        data_path = sink.segment_path(coord.segment, coord.attempt, coord.token)
        records: list[dict[str, Any]] = []
        status = "absent"
        error = None
        if data_path.exists():
            text = data_path.read_text(encoding="utf-8")
            if text == "":
                status = "committed" if group else "staged"
            elif not text.endswith("\n"):
                status = "unreadable"
                error = "torn trailing record"
            elif any(not _is_json_line(line) for line in text.splitlines() if line):
                status = "unreadable"
                error = "a sidecar record is not json"
            else:
                records = [json.loads(line) for line in text.splitlines() if line]
                status = "committed" if group else "staged"
        return Observation(
            side="sidecar",
            coord=coord,
            path=str(data_path),
            exists=data_path.exists(),
            committed=bool(group) and status == "committed",
            status=status,
            written=(group or {}).get("written", {}).get("sidecar", 0),
            error=error,
            ack_line=(group or {}).get("committed_line"),
            rows=len(records),
            record_ids=[r.get("record_id", "?") for r in records],
            records=records,
        )
    info = sink.inspect(coord.segment, coord.attempt, coord.token)
    records = sink.read_records(coord.segment, coord.attempt, coord.token)
    ack = sink.read_ack(coord.segment, coord.attempt, coord.token)
    return Observation(
        side="sidecar",
        coord=coord,
        path=info.path,
        exists=info.status != "absent",
        committed=info.status == "committed",
        status=info.status,
        written=info.written,
        error=info.error,
        ack_line=(ack or {}).get("committed_line"),
        rows=len(records),
        record_ids=[r.get("record_id", "?") for r in records],
        records=records,
    )


def _is_json_line(line: str) -> bool:
    try:
        json.loads(line)
    except json.JSONDecodeError:
        return False
    return True


# ---------------------------------------------------------------------------
# Physical-commit lineage
# ---------------------------------------------------------------------------
def physical_commits(
    ledger_records: Iterable[dict[str, Any]], plan: Plan
) -> dict[int, dict[str, list[Coord]]]:
    """Per segment/side: every attempt that *physically* wrote and acked.

    An attempt that merely *carries* a side does not create a physical
    commit; it references one.  Its reference is validated separately
    (`lineage_problems`), so a broken carry cannot hide behind a
    self-referential entry here.
    """
    out: dict[int, dict[str, list[Coord]]] = {}
    for rec in ledger_records:
        if rec.get("plan_digest") != plan.digest():
            continue
        for side in SIDES:
            ack = rec.get("ack_primary") if side == "primary" else rec.get("ack_sidecar")
            carried = rec.get("carried_primary") if side == "primary" else rec.get("carried_sidecar")
            if ack is None or carried:
                continue
            slot = out.setdefault(rec["segment"]["index"], {}).setdefault(side, [])
            coord = Coord(rec["segment"]["index"], rec["attempt"], rec["token"])
            if coord not in slot:
                slot.append(coord)
    return out


def lineage_problems(
    ledger_records: Iterable[dict[str, Any]], plan: Plan
) -> dict[int, list[str]]:
    """Validate that every carried reference resolves to a real commit."""
    commits = physical_commits(ledger_records, plan)
    problems: dict[int, list[str]] = {}
    for rec in ledger_records:
        if rec.get("plan_digest") != plan.digest():
            continue
        seg = rec["segment"]["index"]
        for side in SIDES:
            carried = rec.get("carried_primary") if side == "primary" else rec.get("carried_sidecar")
            if not carried:
                continue
            coord = Coord(carried["segment"], carried["attempt"], carried["token"])
            known = commits.get(coord.segment, {}).get(side, [])
            if coord not in known:
                problems.setdefault(seg, []).append(
                    f"carried {side} points at segment {coord.segment} attempt {coord.attempt} token {coord.token}, "
                    "which never physically committed"
                )
    return problems


# ---------------------------------------------------------------------------
# Per-segment reconciliation
# ---------------------------------------------------------------------------
def _ack_problem(obs: Observation, seg: Segment) -> str | None:
    if obs.ack_line is None:
        return None
    if not isinstance(obs.ack_line, int) or isinstance(obs.ack_line, bool):
        return "ack committed_line is not an integer"
    if obs.ack_line < seg.start_line or obs.ack_line > seg.end_line:
        return f"ack committed_line {obs.ack_line} outside [{seg.start_line},{seg.end_line}]"
    return None


def _count_status_issue(obs: Observation) -> tuple[str | None, str | None]:
    if obs.status == "unreadable":
        note = obs.error or "unreadable"
        return (ISSUE_TORN if "torn" in note else ISSUE_UNREADABLE), note
    return None, None


def reconcile_segment(
    *,
    plan: Plan,
    source: Source,
    manifest: Manifest,
    head_coords: dict[str, Coord | None],
    commits: dict[str, list[Coord]],
    primary_root: Path,
    sidecar_root: Path,
    lineage_notes: list[str] | None = None,
    group_marker: bool = False,
) -> SegmentVerdict:
    """Reconcile one segment given its head manifest and physical commits."""
    seg = manifest.segment
    verdict = SegmentVerdict(segment=seg.index, attempt=manifest.attempt)
    for note in lineage_notes or []:
        verdict.add(ISSUE_PLAN_MISMATCH, note)

    if manifest.plan_digest != plan.digest():
        verdict.add(ISSUE_PLAN_MISMATCH, "manifest plan digest differs from the current plan")

    def ground_truth(s: Segment) -> tuple[list[str], list[dict[str, Any]]]:
        primary_text, sidecar_text = run_segment(source.slice(s.start_line, s.end_line), s.index, s.start_line)
        ids = [json.loads(ln)["record_id"] for ln in primary_text.splitlines() if ln.strip()]
        rejections = [json.loads(ln) for ln in sidecar_text.splitlines() if ln.strip()]
        return ids, rejections

    expected_ids, expected_rejections = ground_truth(seg)
    verdict.rejected_rows = len(expected_rejections)

    obs: dict[str, Observation | None] = {}
    group = None
    if group_marker and head_coords.get("primary") is not None:
        c = head_coords["primary"]
        group = PrimarySink(primary_root).read_group(c.segment, c.attempt, c.token)
    for side in SIDES:
        coord = head_coords.get(side)
        if coord is None:
            obs[side] = None
            verdict.add(ISSUE_LOST_PRIMARY if side == "primary" else ISSUE_LOST_SIDECAR, f"{side}: no committed attempt to observe")
            continue
        o = (
            observe_primary(primary_root, coord, group)
            if side == "primary"
            else observe_sidecar(sidecar_root, coord, group)
        )
        obs[side] = o
        if side == "primary":
            verdict.primary_coord = o.coord
            verdict.primary_rows = o.rows
            verdict.primary_committed = o.committed
        else:
            verdict.sidecar_coord = o.coord
            verdict.sidecar_rows = o.rows
            verdict.sidecar_committed = o.committed
        problem = _ack_problem(o, seg if o.coord.segment == seg.index else seg)
        if problem:
            verdict.add(ISSUE_DANGLING_ACK, problem)
        if not o.exists:
            verdict.add(ISSUE_LOST_PRIMARY if side == "primary" else ISSUE_LOST_SIDECAR, f"{side}: data absent at {o.path}")
        elif not o.committed:
            if o.status == "unreadable":
                code, note = _count_status_issue(o)
                verdict.add(code or ISSUE_UNREADABLE, note)
            else:
                verdict.add(ISSUE_STAGED, f"{side}: data present but not acknowledged")
        if o.committed:
            extra = [c for c in commits.get(side, []) if c != o.coord]
            if extra:
                which = ISSUE_DUPLICATE_PRIMARY if side == "primary" else ISSUE_DUPLICATE_SIDECAR
                verdict.add(
                    which,
                    f"{side}: additional physical commit(s) beyond the head lineage: "
                    + ", ".join(f"a{c.attempt}/{c.token}" for c in extra[:3]),
                )

    primary_obs = obs["primary"]
    sidecar_obs = obs["sidecar"]

    if primary_obs is not None and primary_obs.committed:
        if primary_obs.rows != len(expected_ids):
            verdict.add(
                ISSUE_COUNT_MISMATCH,
                f"primary has {primary_obs.rows} rows, expected {len(expected_ids)} "
                f"({seg.end_line - seg.start_line} lines - {verdict.rejected_rows} rejected)",
            )
        dups = sorted({r for r in primary_obs.record_ids if primary_obs.record_ids.count(r) > 1})
        if dups:
            verdict.add(ISSUE_DUPLICATE_PRIMARY, f"duplicate primary record ids: {dups[:3]}")
        stray = sorted(set(primary_obs.record_ids) - set(expected_ids))
        if stray:
            verdict.add(ISSUE_ORPHAN_PRIMARY, f"primary rows not produced by this segment's plan: {stray[:3]}")

    if sidecar_obs is not None:
        if sidecar_obs.committed and sidecar_obs.rows != verdict.rejected_rows:
            verdict.add(
                ISSUE_COUNT_MISMATCH,
                f"sidecar has {sidecar_obs.rows} rows, expected {verdict.rejected_rows}",
            )
        for rec in sidecar_obs.records:
            rid = rec.get("record_id", "?")
            line_no = rec.get("line_no")
            if not isinstance(line_no, int) or isinstance(line_no, bool):
                verdict.add(ISSUE_MISSING_PRIMARY, f"sidecar row {rid} has a non-integer line number")
                continue
            owner = next((s for s in plan.segments if s.contains(line_no)), None)
            if not seg.contains(line_no):
                verdict.add(ISSUE_MISSING_PRIMARY, f"sidecar row {rid} line {line_no} is outside its segment")
            elif owner is not None and owner.index != seg.index:
                verdict.add(
                    ISSUE_MISSING_PRIMARY,
                    f"sidecar row {rid} attributed to segment {seg.index} but line {line_no} belongs to"
                    f" segment {owner.index} under this plan",
                )
            elif rec.get("segment") != seg.index:
                verdict.add(
                    ISSUE_MISSING_PRIMARY,
                    f"sidecar row {rid} claims segment {rec.get('segment')} but is filed under {seg.index}",
                )
            elif rec.get("record_id") != f"{seg.index}:{line_no}":
                verdict.add(
                    ISSUE_MISSING_PRIMARY,
                    f"sidecar row id {rid} does not match its origin line {line_no}",
                )
            expected = next((r for r in expected_rejections if r["line_no"] == line_no), None)
            if expected is None:
                verdict.add(ISSUE_MISSING_PRIMARY, f"sidecar row {rid} line {line_no} was not rejected by the operator")
            elif expected["raw"] != rec.get("raw"):
                verdict.add(ISSUE_MISSING_PRIMARY, f"sidecar row {rid} raw text differs from the source")
        dups = sorted({r for r in sidecar_obs.record_ids if sidecar_obs.record_ids.count(r) > 1})
        if dups:
            verdict.add(ISSUE_DUPLICATE_SIDECAR, f"duplicate sidecar record ids: {dups[:3]}")

    if primary_obs is not None and sidecar_obs is not None:
        overlap = sorted(set(primary_obs.record_ids) & set(sidecar_obs.record_ids))
        if overlap:
            verdict.add(ISSUE_ORPHAN_PRIMARY, f"rejected ids present in primary: {overlap[:3]}")
        if not primary_obs.exists and not sidecar_obs.exists:
            verdict.add(ISSUE_MISSING_BOTH, "neither side has any data at the selected coordinates")

    return verdict


# ---------------------------------------------------------------------------
# Run-level reconciliation
# ---------------------------------------------------------------------------
@dataclass
class ReconciliationReport:
    plan_digest: str
    verdicts: list[SegmentVerdict] = field(default_factory=list)
    primary_rows: int = 0
    sidecar_rows: int = 0
    rejected_rows: int = 0
    segments_complete: int = 0

    @property
    def clean(self) -> bool:
        return all(v.clean for v in self.verdicts)

    @property
    def complete(self) -> bool:
        return self.segments_complete == len(self.verdicts) and self.clean

    def as_dict(self) -> dict[str, Any]:
        return {
            "plan_digest": self.plan_digest,
            "clean": self.clean,
            "complete": self.complete,
            "segments": len(self.verdicts),
            "segments_complete": self.segments_complete,
            "primary_rows": self.primary_rows,
            "sidecar_rows": self.sidecar_rows,
            "rejected_rows": self.rejected_rows,
            "dirty_segments": [
                v.as_dict() for v in self.verdicts if not v.clean
            ],
        }


def select_heads(
    ledger_records: Iterable[dict[str, Any]], plan: Plan, *, group_mode: bool = False
) -> dict[int, tuple[Manifest, dict[str, Coord | None]]]:
    """Latest attempt per segment, plus per-side observation coordinates.

    Per side the coordinate is chosen as:

    1. the latest attempt that *committed* that side (following carried
       references to the attempt that physically wrote it);
    2. otherwise the latest attempt that *attempted* that side, so staged,
       torn or absent data at that attempt is surfaced.

    The head manifest stays the latest attempt for reporting; the per-side
    coordinates are what the two halves are actually judged against.  A
    later failed retry therefore cannot erase an earlier durable commit, but
    it still shows up as a note for lineage inspection.
    """
    records = [r for r in ledger_records if r.get("plan_digest") == plan.digest()]

    merged: dict[tuple[int, int], dict[str, Any]] = {}
    for rec in records:
        key = (rec["segment"]["index"], rec["attempt"])
        view = merged.setdefault(
            key,
            {
                "segment": rec["segment"],
                "attempt": rec["attempt"],
                "token": rec["token"],
                "plan_digest": rec["plan_digest"],
                "runner": rec.get("runner", "?"),
                "started_at": rec.get("started_at", ""),
                "finished_at": rec.get("finished_at"),
                "paths": dict(rec.get("paths", {})),
                "ack_primary": None,
                "ack_sidecar": None,
                "carried_primary": None,
                "carried_sidecar": None,
                "attempted": set(),
            },
        )
        for field in ("ack_primary", "ack_sidecar", "carried_primary", "carried_sidecar"):
            if rec.get(field) and not view[field]:
                view[field] = rec[field]
        event = rec.get("event", "")
        for side in SIDES:
            if event.startswith(side):
                view["attempted"].add(side)
        if rec.get("finished_at"):
            view["finished_at"] = rec["finished_at"]

    heads: dict[int, dict[str, Any]] = {}
    for (seg, attempt), view in merged.items():
        prev = heads.get(seg)
        if prev is None or attempt >= prev["attempt"]:
            heads[seg] = view

    out: dict[int, tuple[Manifest, dict[str, Coord | None]]] = {}
    for seg, head_view in heads.items():
        m = Manifest(
            plan_digest=head_view["plan_digest"],
            segment=Segment(**head_view["segment"]),
            attempt=head_view["attempt"],
            token=head_view["token"],
            runner=head_view["runner"],
            started_at=head_view["started_at"],
            finished_at=head_view["finished_at"],
            paths=dict(head_view["paths"]),
            ack_primary=Ack(**head_view["ack_primary"]) if head_view["ack_primary"] else None,
            ack_sidecar=Ack(**head_view["ack_sidecar"]) if head_view["ack_sidecar"] else None,
            carried_primary=head_view["carried_primary"],
            carried_sidecar=head_view["carried_sidecar"],
        )
        created = {}
        for side_idx, side in enumerate(SIDES):
            committed = [
                v
                for v in merged.values()
                if v["segment"]["index"] == seg
                and (v["ack_primary"] if side == "primary" else v["ack_sidecar"]) is not None
            ]
            if committed:
                latest_commit = max(committed, key=lambda v: v["attempt"])
                origin = (
                    latest_commit["carried_primary"] if side == "primary" else latest_commit["carried_sidecar"]
                )
                coord = Coord(origin["segment"], origin["attempt"], origin["token"]) if origin else Coord(
                    seg, latest_commit["attempt"], latest_commit["token"]
                )
            else:
                attempted = [
                    v
                    for v in merged.values()
                    if v["segment"]["index"] == seg and side in v["attempted"]
                ]
                pick = max(attempted, key=lambda v: v["attempt"]) if attempted else head_view
                coord = Coord(seg, pick["attempt"], pick["token"])
            created[side] = coord
        out[seg] = (m, created)
    return out


def reconcile_grouped_plan(
    *,
    plan: Plan,
    source: Source,
    ledger_records: Iterable[dict[str, Any]],
    primary_root: Path,
    sidecar_root: Path,
) -> ReconciliationReport:
    """Reconcile the coupled/group-commit runner.

    A group attempt is durable only when its group marker exists.  Without the
    marker both sides are staged, even if both data files exist, because the
    strategy deliberately withholds authority until the single decision.
    """
    from .batch import GROUP_EVENT
    from .sinks import PrimarySink

    records = [r for r in ledger_records if r.get("plan_digest") == plan.digest()]

    # Per segment: prefer the highest attempt that holds a group marker;
    # if none exists, surface the highest *attempted* one so staged data is
    # visible rather than ignored.
    committed_attempts: dict[int, dict[str, Any]] = {}
    latest_attempts: dict[int, dict[str, Any]] = {}
    for rec in records:
        seg = rec["segment"]["index"]
        prev_any = latest_attempts.get(seg)
        if prev_any is None or rec["attempt"] >= prev_any["attempt"]:
            latest_attempts[seg] = rec
        if rec.get("event") == GROUP_EVENT:
            prev = committed_attempts.get(seg)
            if prev is None or rec["attempt"] >= prev["attempt"]:
                committed_attempts[seg] = rec

    markers = PrimarySink(primary_root)
    report = ReconciliationReport(plan_digest=plan.digest())
    for seg in plan.segments:
        rec = committed_attempts.get(seg.index) or latest_attempts.get(seg.index)
        if rec is None:
            v = SegmentVerdict(segment=seg.index, attempt=-1)
            v.add(ISSUE_MISSING_BOTH, "no manifest exists for this segment in the current plan generation")
            report.verdicts.append(v)
            continue
        committed = markers.read_group(seg.index, rec["attempt"], rec["token"])
        marker = committed is not None
        manifest = Manifest(
            plan_digest=rec["plan_digest"],
            segment=Segment(**rec["segment"]),
            attempt=rec["attempt"],
            token=rec["token"],
            runner=rec.get("runner", "?"),
            started_at=rec.get("started_at", ""),
            finished_at=rec.get("finished_at"),
            paths=dict(rec.get("paths", {})),
            ack_primary=(
                Ack("primary", seg.end_line, rec["token"], (committed or {}).get("written", {}).get("primary", 0))
                if marker
                else None
            ),
            ack_sidecar=(
                Ack("sidecar", seg.end_line, rec["token"], (committed or {}).get("written", {}).get("sidecar", 0))
                if marker
                else None
            ),
        )
        coords = {
            side: Coord(seg.index, rec["attempt"], rec["token"])
            for side in SIDES
        }
        verdict = reconcile_segment(
            plan=plan,
            source=source,
            manifest=manifest,
            head_coords=coords,
            commits={},
            primary_root=primary_root,
            sidecar_root=sidecar_root,
            group_marker=True,
        )
        report.verdicts.append(verdict)
        report.primary_rows += verdict.primary_rows if verdict.primary_committed else 0
        report.sidecar_rows += verdict.sidecar_rows if verdict.sidecar_committed else 0
        report.rejected_rows += verdict.rejected_rows
        if verdict.complete:
            report.segments_complete += 1
    return report


def reconcile_plan(
    *,
    plan: Plan,
    source: Source,
    ledger_records: Iterable[dict[str, Any]],
    primary_root: Path,
    sidecar_root: Path,
    only_segments: list[int] | None = None,
) -> ReconciliationReport:
    """Reconcile every segment head against disk and the plan."""
    records = list(ledger_records)
    commits = physical_commits(records, plan)
    lineage = lineage_problems(records, plan)
    heads = select_heads(records, plan)
    report = ReconciliationReport(plan_digest=plan.digest())

    for seg in plan.segments:
        if only_segments is not None and seg.index not in only_segments:
            continue
        head = heads.get(seg.index)
        if head is None:
            v = SegmentVerdict(segment=seg.index, attempt=-1)
            v.add(ISSUE_MISSING_BOTH, "no manifest exists for this segment in the current plan generation")
            report.verdicts.append(v)
            continue
        manifest, coords = head
        verdict = reconcile_segment(
            plan=plan,
            source=source,
            manifest=manifest,
            head_coords=coords,
            commits=commits.get(seg.index, {}),
            primary_root=primary_root,
            sidecar_root=sidecar_root,
            lineage_notes=lineage.get(seg.index, []),
        )
        report.verdicts.append(verdict)
        report.primary_rows += verdict.primary_rows if verdict.primary_committed else 0
        report.sidecar_rows += verdict.sidecar_rows if verdict.sidecar_committed else 0
        report.rejected_rows += verdict.rejected_rows
        if verdict.complete:
            report.segments_complete += 1

    return report
