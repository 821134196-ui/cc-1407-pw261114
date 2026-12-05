"""A deliberately strict operator: either a line parses fully or it is rejected.

Parsing is pure with respect to the segment: given raw text and a manifest
plan it returns primary results and rejected rows with line-number origin.
"""

from __future__ import annotations

import json

from .model import Rejection


def _parse_line(raw: str, line_no: int, segment: int) -> tuple[str | None, str | None]:
    """Return (value, None) or (None, reason)."""
    if raw == "":
        return None, "empty line"
    try:
        obj = json.loads(raw)
    except json.JSONDecodeError as exc:
        return None, f"invalid json: {exc.msg}"
    if not isinstance(obj, dict):
        return None, f"not an object: {type(obj).__name__}"
    if "id" not in obj:
        return None, "missing field: id"
    if "value" not in obj:
        return None, "missing field: value"
    if not isinstance(obj["value"], int) or isinstance(obj["value"], bool):
        return None, "value is not an integer"
    return (
        json.dumps(
            {"record_id": f"{segment}:{line_no}", "segment": segment, "line_no": line_no, "value": obj["value"]},
            sort_keys=True,
        ),
        None,
    )


def run_segment(lines: list[str], segment: int, first_line: int, origin: str = "op"):
    """Yield (primary_line, Rejection) pairs for one segment.

    ``lines`` is the raw slice for the segment, ``first_line`` the absolute
    source line number of its first element.  Both outputs are purely
    derived, so re-executing the same plan yields the same rows.
    """
    results: list[str] = []
    rejections: list[tuple[int, str, str]] = []
    for offset, raw in enumerate(lines):
        line_no = first_line + offset
        value, reason = _parse_line(raw, line_no, segment)
        if value is not None:
            results.append(value)
        else:
            rejections.append((segment, line_no, raw, reason or "unknown"))

    primary = "".join(line + "\n" for line in results)
    sidecar = "".join(
        json.dumps(
            Rejection(segment=s, line_no=n, raw=raw, reason=reason, origin=origin).as_dict(),
            sort_keys=True,
            ensure_ascii=False,
        )
        + "\n"
        for s, n, raw, reason in rejections
    )
    return primary, sidecar
