"""Two sinks with intentionally different durability semantics.

Primary sink
    Writes the whole segment payload to a temp file, fsyncs and renames it
    into place, then writes an ack marker atomically.  A crash can therefore
    leave either (no data, no ack), (data, no ack = staged) or (data, ack).

Sidecar sink
    Appends one newline-terminated JSON record at a time and fsyncs, so a
    crash may leave a *torn* trailing record.  It too writes an ack marker
    after the fsync, which can fail independently of the primary marker.
    That asymmetry is the whole point: one side can be committed while the
    other is staged, absent or unreadable.

Both write to attempt-scoped paths.  Re-execution after a crash never
overwrites an older attempt's files, so a duplicate task leaves behind
evidence that reconciliation can inspect.
"""

from __future__ import annotations

import json
import os
import tempfile
from dataclasses import dataclass
from pathlib import Path

from .model import Ack, Sidecar


class SinkError(RuntimeError):
    """Raised by an injected fault, to model a sink that dies mid-commit."""


@dataclass
class FaultSpec:
    """Deterministic fault injection.

    ``sink`` is "primary" or "sidecar"; ``segment`` is a segment index or
    "*"; ``phase`` is one of "before_data", "after_data", "after_ack".
    """

    sink: str
    segment: int | str
    phase: str


def _fsync_dir(path: Path) -> None:
    fd = os.open(str(path), os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _atomic_write(path: Path, text: str) -> None:
    fd, tmp = tempfile.mkstemp(dir=str(path.parent), prefix=path.name + ".", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(text)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
        _fsync_dir(path.parent)
    except BaseException:
        try:
            os.unlink(tmp)
        except FileNotFoundError:
            pass
        raise


class Sink:
    name = "?"

    def __init__(self, root: Path) -> None:
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)

    def segment_path(self, segment: int, attempt: int, token: str) -> Path:
        return self.root / f"seg-{segment:04d}-a{attempt}-{token}.{self.suffix}"

    def ack_path(self, segment: int, attempt: int, token: str) -> Path:
        return self.root / f"seg-{segment:04d}-a{attempt}-{token}.ack.json"

    def group_path(self, segment: int, attempt: int, token: str) -> Path:
        return self.root / f"seg-{segment:04d}-a{attempt}-{token}.group.json"

    suffix = "out"

    def prepare_data(self, *, segment, attempt, token, payload, fault) -> Path:
        """Write payload data without acknowledging it."""
        raise NotImplementedError

    def write_ack(self, *, segment, attempt, token, ack: Ack) -> Path:
        _atomic_write(self.ack_path(segment, attempt, token), json.dumps(ack.as_dict(), sort_keys=True) + "\n")
        return self.ack_path(segment, attempt, token)

    def write_group(self, *, segment, attempt, token, marker: dict) -> Path:
        """Write the single group marker that makes both sides durable."""
        _atomic_write(self.group_path(segment, attempt, token), json.dumps(marker, sort_keys=True) + "\n")
        return self.group_path(segment, attempt, token)

    def read_group(self, segment: int, attempt: int, token: str) -> dict | None:
        p = self.group_path(segment, attempt, token)
        if not p.exists():
            return None
        try:
            return json.loads(p.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return None

    def commit(
        self,
        *,
        segment: int,
        attempt: int,
        token: str,
        runner: str,
        payload: str,
        committed_line: int,
        fault: FaultSpec | None,
    ) -> Ack:
        raise NotImplementedError

    def read_ack(self, segment: int, attempt: int, token: str) -> dict | None:
        p = self.ack_path(segment, attempt, token)
        if not p.exists():
            return None
        try:
            return json.loads(p.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return None

    def inspect(self, segment: int, attempt: int, token: str) -> Sidecar:
        raise NotImplementedError


class PrimarySink(Sink):
    """Whole-file atomic landing."""

    name = "primary"
    suffix = "out"

    def _fault_phase(self, fault: FaultSpec | None, segment: int, phase: str) -> None:
        if fault and fault.sink == self.name and fault.segment in ("*", segment) and fault.phase == phase:
            raise SinkError(f"injected fault: {self.name} {phase}")

    def prepare_data(self, *, segment, attempt, token, payload, fault) -> Path:
        data_path = self.segment_path(segment, attempt, token)
        self._fault_phase(fault, segment, "before_data")
        try:
            _atomic_write(data_path, payload)
        except OSError as exc:
            raise SinkError(str(exc)) from exc
        self._fault_phase(fault, segment, "after_data")
        return data_path

    def commit(self, *, segment, attempt, token, runner, payload, committed_line, fault) -> Ack:
        data_path = self.prepare_data(
            segment=segment, attempt=attempt, token=token, payload=payload, fault=fault
        )
        ack = Ack(
            sink=self.name,
            committed_line=committed_line,
            token=token,
            written=len(payload.encode()),
        )
        self.write_ack(segment=segment, attempt=attempt, token=token, ack=ack)
        self._fault_phase(fault, segment, "after_ack")
        return ack

    def inspect(self, segment, attempt, token) -> Sidecar:
        data_path = self.segment_path(segment, attempt, token)
        ack = self.read_ack(segment, attempt, token)
        if not data_path.exists():
            return Sidecar(path=str(data_path), written=0, status="absent")
        text = data_path.read_text(encoding="utf-8")
        if ack is None:
            return Sidecar(path=str(data_path), written=len(text), status="staged")
        return Sidecar(path=str(data_path), written=len(text), status="committed")


class SidecarSink(Sink):
    """Record-at-a-time append landing; can tear mid-record."""

    name = "sidecar"
    suffix = "jsonl"

    def _fault_phase(self, fault: FaultSpec | None, segment: int, phase: str) -> None:
        if fault and fault.sink == self.name and fault.segment in ("*", segment) and fault.phase == phase:
            raise SinkError(f"injected fault: {self.name} {phase}")

    def prepare_data(self, *, segment, attempt, token, payload, fault) -> Path:
        data_path = self.segment_path(segment, attempt, token)
        self._fault_phase(fault, segment, "before_data")
        records = payload.splitlines(keepends=True)
        # Attempt-scoped token means the path cannot already exist; append
        # mode lets the torn-record fault leave a partial trailing line.
        with open(data_path, "a", encoding="utf-8", newline="\n") as handle:
            for i, record in enumerate(records):
                if (
                    fault
                    and fault.sink == self.name
                    and fault.segment in ("*", segment)
                    and fault.phase == "torn"
                    and i == 0
                    and len(records) > 1
                ):
                    # Half a record, no newline: the append is not atomic.
                    handle.write(record[: max(1, len(record) // 2)])
                    handle.flush()
                    os.fsync(handle.fileno())
                    raise SinkError("injected fault: sidecar torn record")
                handle.write(record)
            handle.flush()
            os.fsync(handle.fileno())
        self._fault_phase(fault, segment, "after_data")
        return data_path

    def commit(self, *, segment, attempt, token, runner, payload, committed_line, fault) -> Ack:
        data_path = self.prepare_data(
            segment=segment, attempt=attempt, token=token, payload=payload, fault=fault
        )
        ack = Ack(
            sink=self.name,
            committed_line=committed_line,
            token=token,
            written=len(payload.encode()),
        )
        self.write_ack(segment=segment, attempt=attempt, token=token, ack=ack)
        self._fault_phase(fault, segment, "after_ack")
        return ack

    def inspect(self, segment, attempt, token) -> Sidecar:
        data_path = self.segment_path(segment, attempt, token)
        ack = self.read_ack(segment, attempt, token)
        if not data_path.exists():
            return Sidecar(path=str(data_path), written=0, status="absent")
        text = data_path.read_text(encoding="utf-8")
        # A segment with zero rejections legitimately has an empty sidecar;
        # an empty file with an ack is a completed zero-record commit.
        if text == "":
            if ack is not None:
                return Sidecar(path=str(data_path), written=0, status="committed")
            return Sidecar(path=str(data_path), written=0, status="staged")
        if not text.endswith("\n"):
            return Sidecar(path=str(data_path), written=len(text), status="unreadable", error="torn trailing record")
        for n, line in enumerate(text.splitlines(), start=1):
            try:
                json.loads(line)
            except json.JSONDecodeError:
                return Sidecar(path=str(data_path), written=len(text), status="unreadable", error=f"line {n} is not json")
        if ack is None:
            return Sidecar(path=str(data_path), written=len(text), status="staged")
        return Sidecar(path=str(data_path), written=len(text), status="committed")

    def read_records(self, segment, attempt, token) -> list[dict]:
        p = self.segment_path(segment, attempt, token)
        if not p.exists():
            return []
        out = []
        for line in p.read_text(encoding="utf-8").splitlines():
            try:
                out.append(json.loads(line))
            except json.JSONDecodeError:
                continue
        return out
