"""Durable append-only manifest ledger and source loading."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
from typing import Any

from .model import Manifest, manifest_from_dict, now_iso


def fsync_dir(path: Path) -> None:
    fd = os.open(str(path), os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def append_fsync(path: Path, line: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    created = not path.exists()
    with open(path, "a", encoding="utf-8", newline="\n") as handle:
        handle.write(line.rstrip("\n") + "\n")
        handle.flush()
        os.fsync(handle.fileno())
    if created:
        fsync_dir(path.parent)


class Ledger:
    """One JSON record per manifest update.

    A segment attempt produces several records (started, primary ack,
    sidecar ack, finished).  Readers take the last record per
    (segment, attempt); reconciliation treats the full history as evidence.
    """

    def __init__(self, root: Path) -> None:
        self.path = Path(root) / "manifests.jsonl"

    def append(self, manifest: Manifest, *, event: str) -> None:
        rec = {"event": event, "recorded_at": now_iso(), **manifest.as_dict()}
        append_fsync(self.path, json.dumps(rec, sort_keys=True, ensure_ascii=False))

    def history(self) -> list[dict[str, Any]]:
        if not self.path.exists():
            return []
        out: list[dict[str, Any]] = []
        for line in self.path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            try:
                out.append(json.loads(line))
            except json.JSONDecodeError:
                # A torn ledger line is itself crash evidence; skip it.
                continue
        return out

    def latest_attempts(self, plan_digest: str | None = None) -> dict[tuple[int, int], Manifest]:
        latest: dict[tuple[int, int], Manifest] = {}
        for rec in self.history():
            if plan_digest is not None and rec.get("plan_digest") != plan_digest:
                continue
            key = (rec["segment"]["index"], rec["attempt"])
            latest[key] = manifest_from_dict(rec)
        return latest

    def attempts_for_segment(self, segment: int, plan_digest: str | None = None) -> list[Manifest]:
        return [m for (seg, _), m in self.latest_attempts(plan_digest).items() if seg == segment]


class Source:
    def __init__(self, path: Path) -> None:
        self.path = Path(path)
        self.raw = self.path.read_bytes()
        # splitlines mirrors the operator's line boundary model exactly.
        self.lines = self.raw.decode("utf-8").splitlines()
        self.digest = hashlib.sha256(self.raw).hexdigest()

    @property
    def count(self) -> int:
        return len(self.lines)

    def slice(self, start: int, end: int) -> list[str]:
        return self.lines[start:end]
