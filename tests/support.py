"""Small helpers shared by tests: temp workspaces and source fixtures."""

from __future__ import annotations

import json
import sys
import tempfile
import shutil
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from stagectl.storage import Source, Ledger  # noqa: E402
from stagectl.plan import build_plan  # noqa: E402


def make_source(root: Path, n: int = 20, reject_every: int = 5, name: str = "src.jsonl") -> Path:
    """Write a JSONL source where every ``reject_every``-th line is unparseable."""
    lines = []
    for i in range(n):
        if reject_every and i % reject_every == 0:
            lines.append(f"!! not json line {i}")
        else:
            lines.append(json.dumps({"id": i, "value": i}))
    path = root / name
    path.write_text("\n".join(lines) + ("\n" if lines else ""), encoding="utf-8")
    return path


class Workspace:
    """Temp directory with stable sub-locations for both sinks and the ledger."""

    def __init__(self, n: int = 20, segment_size: int = 4, reject_every: int = 5):
        self.root = Path(tempfile.mkdtemp(prefix="stagectl-test-"))
        self.src = make_source(self.root, n=n, reject_every=reject_every)
        self.source = Source(self.src)
        self.plan = build_plan(self.source, operator="strict", segment_size=segment_size, source_path=str(self.src))
        self.primary = self.root / "primary"
        self.sidecar = self.root / "sidecar"
        self.ledger = Ledger(self.root)

    def runner(self, **kwargs):
        from stagectl.runner import Runner

        kwargs.setdefault("runner_name", "t")
        return Runner(
            plan=self.plan,
            source=self.source,
            primary_root=self.primary,
            sidecar_root=self.sidecar,
            ledger=self.ledger,
            **kwargs,
        )

    def reconcile(self, only_segments=None):
        from stagectl.reconcile import reconcile_plan

        return reconcile_plan(
            plan=self.plan,
            source=self.source,
            ledger_records=self.ledger.history(),
            primary_root=self.primary,
            sidecar_root=self.sidecar,
            only_segments=only_segments,
        )

    def close(self) -> None:
        shutil.rmtree(self.root, ignore_errors=True)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
