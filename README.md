# stagectl

A batch executor for an operator that produces **two outputs from one pass**:

| output | content | landing |
|---|---|---|
| primary | one parsed record per accepted source line | whole-file atomic write + per-segment ack |
| sidecar | raw text + reason for every line the operator rejects | record-at-a-time append + independent ack |

Both are derived from the same segment, but they land by rules with different
failure modes. One side can therefore be durable while the other is staged,
torn, missing, or unreadable. `stagectl` makes every such state explicit and
recoverable instead of hoping the pair commits together.

## Quick start

```bash
python -m stagectl run  src.jsonl --workdir out --segment-size 4 --concurrency 4
python -m stagectl reconcile src.jsonl --workdir out
python -m stagectl resume src.jsonl --workdir out --concurrency 4
python -m stagectl compare src.jsonl --segment-size 4 --concurrency 4 \
    --fault-sink sidecar --fault-segment 1 --fault-phase after_data
```

Exit code is `0` only when reconciliation reports every segment complete and
clean, `1` otherwise. Fault injection is deterministic:
`--fault SINK:SEGMENT:PHASE` with sink `primary|sidecar|group` and phase
`before_data|after_data|after_ack|torn`.

Run the tests:

```bash
python -m unittest discover -s tests -t .
```

## The model

**Segments.** The plan partitions the source into half-open line ranges
`[start,end)`. It is a function of the source bytes and `segment_size` only —
never of worker count. `plan.digest()` is the generation key; manifests from a
different generation are not resumable and reconciliation reports them as
missing rather than mixing them in.

**Attempts and tokens.** Every (segment, attempt) has a random token and
attempt-scoped paths. Re-execution never overwrites an earlier attempt's files,
so a duplicate task leaves auditable evidence instead of silently clobbering.

**Per-side acks.** The primary side writes its data file then its ack; the
sidecar side appends and fsyncs per record then writes its own ack. Acks are
written independently. A segment is complete only when *both* acks exist.

**Carrying.** The ledger records, for a resumed attempt, which earlier
attempt/token physically holds each already-durable side. A resume carries
those sides — it does not re-execute or rewrite them — and reconciliation
follows the carry reference to observe the origin on disk. Carried references
that do not resolve to a real physical commit are reported.

**Reconciliation.** For each segment it re-runs the operator for ground truth
and then checks, against disk:

| issue | meaning |
|---|---|
| `LOST_PRIMARY` / `LOST_SIDECAR` | expected data absent |
| `STAGED_DATA` | data present, no ack (crash between data and ack) |
| `TORN_RECORD` / `UNREADABLE_SIDECAR` | torn append / non-JSON record |
| `COUNT_MISMATCH` | primary rows ≠ lines−rejected, or sidecar rows ≠ rejected |
| `MISSING_PRIMARY` | sidecar row outside its segment, wrong owner, or raw text disagrees with source |
| `ORPHAN_PRIMARY` | rejected record id appears in primary output |
| `DUPLICATE_PRIMARY` / `DUPLICATE_SIDECAR` | duplicate ids or a second physical commit |
| `DANGLING_ACK` | ack line outside segment bounds |
| `PLAN_MISMATCH` | manifest generation differs from the current plan |
| `MISSING_BOTH` | no manifest for a segment in this generation |

**Cancellation.** `request_cancel()` is checked before each segment and before
each side. Nothing is deleted; in-flight sides finish their durable commit or
stay staged. A cancelled run is always safe to reconcile and resume. Because
the check sits *between* sides, a cancel can leave primary committed and
sidecar absent — which is exactly the half-commit state resume exists for.

## Two commit strategies, priced

`stagectl.batch` implements the alternative: bind both outputs behind one
group marker, one all-or-nothing decision per segment. `stagectl.bench` runs
both against identical plans and faults.

Observed on a 10-segment plan, `--fault sidecar:2:after_data`, concurrency 4:
the table below is what the tests assert; exact fsync counts depend on the
marker write.

| | decoupled + reconcile | grouped commit |
|---|---|---|
| first pass side executions | 20 | 20 |
| recovery executions | **1** (only the missing side) | **2** (whole segment replayed) |
| fsync barriers | 42 | 63 |
| readable halves in the faulted segment right after the failure | **1** | **0** |
| surviving-but-unacknowledged data | 1 | 2 |
| final rows (primary / sidecar) | 32 / 8 | 32 / 8 |

The cost is not in the happy path — both execute the same 20 sides. It moves
to four places:

1. **Retries.** Decoupled pays for exactly the missing half; grouped pays for
   the whole segment, including a half whose data may already be intact.
2. **Barriers.** Grouped needs an extra marker write per segment and an extra
   fsync on retry; decoupled needs one ack per side.
3. **Decision recording.** In grouped commit the durable decision and the
   record of it are two separate writes. A crash between them leaves a
   segment that reconciliation reads as committed but the runner, whose
   frontier comes from the ledger, replays. This is pinned by
   `test_crash_after_marker_is_durable_but_ledger_blind`.
4. **Visibility and reasoning.** Decoupled exposes each half as soon as it is
   durable and forces you to reconcile before trusting the union. Grouped
   never exposes a half, but a crash before the marker strands *both* data
   files with no independent acknowledgement — two sides of work to discard
   rather than one to reuse.

The decoupled path accepts more complex bookkeeping (per-side acks, carrying,
cross-attempt duplicate detection) in exchange for bounded retry work and
early availability of the primary output. The grouped path is simpler to
reason about but its recovery unit is the whole segment, and a torn sidecar
poisons the group even though the primary half is fine.

## Layout

```
stagectl/
  model.py        plan digest, segments, manifests, acks, rejections, issue codes
  operator.py     strict line parser; deterministic dual outputs
  plan.py         segmentation, plan document, ground-truth verification
  sinks.py        primary (atomic rename) and sidecar (append, may tear) landing
  storage.py      source loading and fsync'd append-only manifest ledger
  runner.py       per-side commit, carrying resume, cancellation
  reconcile.py    per-segment verification and head/lineage resolution
  batch.py        grouped-commit baseline
  bench.py        cost comparison of the two strategies
  __main__.py     CLI
tests/            36 unit/integration tests
```
