# Clinical Trial Event Ledger — regulated event-sourced pipeline

> **Append-only pipeline at 10,000 reports/min (10,627 records incl. 1% duplicates), p99 16.5–33.5 ms; rebuild from zero in 11.5–12.1 s with a blue-green swap; 100% duplicate suppression at 1% injection.** Synthetic data only. This is a HIPAA-aligned design exercise, **not** a HIPAA-certified system.

A clinical-trial adverse-event ledger: producers emit immutable events, the
system validates and deduplicates them, persists an auditable log, and projects
read models. Every mutation is traceable to an actor and timestamp. Replay
rebuilds the read models without downtime.

## 1. Problem

Adverse-event reporting is a correctness problem before it is a throughput
problem. Sites retry submissions; the same report arrives twice. A late event
arrives after a dashboard has already been read. A schema gains a required
field and old consumers break. An auditor asks who changed a severity and when.
A free-text note contains an email, a phone number or an MRN. A projection
handler hits a poison message and stops advancing.

The naive design — write directly to a read table, retry on error, replay in
place — fails all of these: retries duplicate rows, in-place replay exposes
partial state, there is no immutable audit trail, and PHI leaks into logs.

This project makes the invariants testable:

- the append-only log is the source of truth; read models are disposable;
- exactly-once is end-to-end: producer idempotence **plus** consumer dedup;
- rebuilds are blue-green with an atomic reader-pointer swap;
- projection lag is measured in seconds, not message count;
- schemas evolve backward-compatibly with explicit upcasters;
- PHI-like fields are redacted before indexing and logging;
- duplicates, malformed records, schema mismatches and consumer crashes are
  injected on purpose.

The target signal is a reproducible number: 10k reports/min, p99 latency,
rebuild time, and 100% duplicate suppression.

## 2. Constraints

- **Append-only log.** `event_log` is an audit log. The projector never updates
  or deletes a historical event.
- **Exactly-once to the read model.** Kafka EOS v2 covers producer → broker; a
  consumer dedup table keyed by `eventId` covers consumer → Postgres.
- **Blue-green rebuild.** Replay from offset 0 into the inactive projection,
  catch up to the live tail, swap under an advisory lock. In-place replay is
  out of scope.
- **Lag in seconds.** `ledger_projection_lag_seconds` is the operational signal;
  offset lag is not, because transaction control markers leave a permanent `1`.
- **Schema governance.** Avro + Schema Registry, BACKWARD compatibility, v1
  events upcast to v2 (`status` defaults to `"open"`).
- **PHI control.** Redact email, phone, MRN and SSN before indexing/logging.
- **Synthetic data only.** No real PHI. The repo demonstrates HIPAA-aligned
  patterns and never claims compliance.
- **Scope.** Single region, local Docker, one Kafka partition, 7-day retention
  and dedup TTL, no auth, no multi-region, no UI.
- **SLOs.** p99 < 100 ms end-to-end, projection lag < 5 s, 100% duplicate
  suppression at 1% injection, zero steady-state DLQ.

## 3. Architecture

```mermaid
flowchart LR
  P[Producer<br/>EOS v2] -->|Avro + schema id| K[(Kafka<br/>clinical.events)]
  K -->|read_committed| C[Projector<br/>validate / dedup / redact]
  C -->|atomic batch| PG[(Postgres)]
  PG --> E[event_log<br/>append-only audit]
  PG --> D[processed_events<br/>dedup ledger]
  PG --> A[projection_a]
  PG --> B[projection_b]
  C -->|invalid| Q[(DLQ<br/>clinical.events.dlq)]
  R[Rebuild<br/>offset 0 -> inactive] --> B
  R -->|atomic pointer swap| A
  API[HTTP API] -->|active pointer| A
  API -->|active pointer| B
```

**Producer.** The transactional producer writes reports and severity changes
with `acks=all`, a `TransactionalID`, and Confluent-framed Avro. `PrepareSchemas`
registers v1 before v2 and asserts BACKWARD compatibility. The Kafka key is the
`aggregateId`, so one subject's events stay ordered.

**Schema Registry.** Stores the writer schemas under
`clinical.AdverseEventReported-value` and
`clinical.AdverseEventSeverityChanged-value`. The decoder resolves the schema id
from the wire header, then runs the upcaster. See [`EVENTS.md`](EVENTS.md).

**Kafka.** One partition in this project. `read_committed` consumers see only
committed transactions up to the Last Stable Offset. Invalid records are routed
to the DLQ with diagnostic headers.

**Projector.** A consumer group with manual commits. It validates, decodes,
upcasts, redacts and applies a batch in one Postgres transaction: dedup insert,
audit row, read-model mutation and watermark update. The advisory lock
`0x4C4544474552` serialises live batches and the rebuild swap. See
[`IDEMPOTENCY.md`](IDEMPOTENCY.md).

**Postgres.** `event_log` is the append-only audit; `processed_events` is the
dedup ledger; `projection_state` holds the active schema and last offset;
`projection_a` and `projection_b` are the blue-green read models.

**Rebuild.** Consumes the log from offset 0 into the inactive projection,
compares its last data offset with the live watermark, waits for a short quiet
period, then calls `SwapProjection` under the advisory lock. See
[`REBUILD.md`](REBUILD.md).

**HTTP API.** `/healthz`, `/readyz`, `/metrics`, `/v1/adverse-events`,
`/v1/adverse-events/{aggregateId...}`, `/v1/events/{eventId}`,
`/v1/projection`, and an optional Throttle-gated `POST /v1/events`. Reads resolve
the active pointer every request, so the swap is invisible to callers.

**Failure boundary.** If Kafka is down, the producer retries and the consumer
stops advancing; the audit log is the durable truth. If the registry is down,
startup and schema changes fail closed. If Postgres is down, the projector
retries the batch; the dedup/audit/read-model transaction is atomic. If a poison
message arrives, it goes to the DLQ and the offset advances. If a lock holder
stalls, the fencing token (in the sibling Throttle project) rejects the late
write.

### Failure-mode table

| Failure | Mechanism | Control | Verified by |
|---|---|---|---|
| Duplicate submission | At-least-once delivery + producer retry | Consumer dedup keyed by `eventId`, windowed TTL | `ledger inject duplicate`; `TestConsumerCrashRecovery` |
| Schema evolution breaks old consumers | New required field | Avro + Schema Registry, BACKWARD compatibility, upcasters | `schemareg` compatibility test; `ledger inject schema-mismatch` |
| Projection permanently behind | Poison message / handler loop | Dead-letter topic, lag alert in seconds, blue-green rebuild | `ledger inject malformed`; `make rebuild` |
| PHI leaks into logs | Stack traces include payload | Field-level redaction before indexing/logging | `internal/event` redaction tests; `notesRedacted` in the API |
| Rebalance double-write | Uncommitted offset | Idempotent write keyed by `eventId`, not offset | `TestConsumerCrashRecovery` |

### Quick start

```sh
# from the repo root: Kafka, Schema Registry, Postgres
docker compose up -d
cd clinical-ledger

make init          # register schemas, create topics, migrate Postgres
make serve         # terminal 1: projector + API on :8090
make produce       # terminal 2: 500 synthetic reports
make rebuild       # terminal 3: blue-green rebuild + swap
make bench         # 60 s, 10k reports/min, writes RESULTS.md + results.json
```

Optional: `cp .env.example .env` and export it to change ports, rates or the
dedup TTL. The `POST /v1/events` endpoint can be admission-gated by the sibling
[Throttle](../throttle/) service via `LEDGER_THROTTLE_URL`.

## 4. Eval / Bench Method

**Hardware.** 10-core Apple M1 Pro (macOS), Docker Desktop running Kafka,
Schema Registry and Postgres locally. This is the same host class used for the
[Throttle](../throttle/) benchmarks; absolute numbers are local-laptop numbers,
not production capacity claims.

**Versions.** Go 1.27.4, Apache Kafka 3.9.0 (KRaft), Confluent Schema Registry
7.7.1, Postgres 16.14.

**Command.** From `clinical-ledger/`:

```sh
make bench
# equivalent to:
go run ./cmd/ledger bench -out RESULTS.md -json results.json
```

The bench creates `trial_bench` if needed, resets it, and uses a unique topic
`clinical.bench.events.<runID>` with a unique consumer group. It does not modify
the demo `trial` tables or projections.

**Workload.** 10,000 reports per minute for 60 s (166.7 reports/s), 1% duplicate
records, 10% v1 writer schema, 5% severity changes, seed 42. The producer flushes
once per 100 ms tick, so the transaction window contributes at most ~100 ms to
latency. The measured run produced 10,000 reports and 10,627 records.

**End-to-end latency.** `event_log.projected_at - event_log.occurred_at`, in
milliseconds, over the run window. It includes producer batching, Kafka commit,
consumer poll, decode/validate/redact, the Postgres transaction and commit.

**Rebuild.** After the load, the bench starts a reader loop that resolves the
active pointer and lists events every 10 ms. It then runs the blue-green rebuild
from offset 0, swaps, and records the duration, replayed records, reads and read
errors. The reader loop is the replay-isolation check: it must never see a
partial projection.

**Runs and variance.** Run A is the pre-fix baseline (flush every 100 records).
Runs B and C use the final 100 ms flush. The committed [`RESULTS.md`](RESULTS.md)
is Run C. The p99 varied 16.5–33.5 ms across the two final runs; the max was
stable at ~56–57 ms. Rebuild time varied 11.5–12.1 s (~5%). The bench is a single
60 s run; run it twice to see the tail variance on your host.

## 5. Numbers

### Throughput and correctness

| Metric | Run A (100-record flush) | Run B (100 ms flush) | Run C (100 ms flush) |
|---|---|---|---|
| Reports produced | 10,000 | 10,000 | 10,000 |
| Records produced | 10,627 | 10,627 | 10,627 |
| Reports/min (measured) | 9,999 | 9,998 | 9,999 |
| Ingest rate | 177.1 records/s | 177.1 records/s | 177.1 records/s |
| Duplicate records injected | 116 | 116 | 116 |
| Duplicates suppressed | 116 (100%) | 116 (100%) | 116 (100%) |
| v1 reports upcast | 969 | 969 | 969 |
| Severity changes | 511 | 511 | 511 |
| Unique events / dedup rows | 10,511 / 10,511 | 10,511 / 10,511 | 10,511 / 10,511 |
| Projection rows | 6,329 | 6,329 | 6,329 |

### End-to-end latency

| Run | p50 | p95 | p99 | max |
|---|---|---|---|---|
| A (100-record flush) | 320.78 ms | 539.54 ms | 610.73 ms | 627.34 ms |
| B (100 ms flush) | 8.99 ms | 14.95 ms | 33.50 ms | 57.35 ms |
| C (100 ms flush) | 9.05 ms | 13.35 ms | 16.49 ms | 56.43 ms |

Run A is the measured negative result: batching 100 records at 10k/min creates a
~600 ms queueing window. Flushing every 100 ms removed most of it without
changing throughput. This is the trade-off that drove the final configuration.

### Blue-green rebuild

| Metric | Run B | Run C |
|---|---|---|
| Records replayed | 10,627 | 10,627 |
| Read-model rows | 6,329 | 6,329 |
| Duration | 11.50 s | 12.14 s |
| Throughput | ~924 records/s | ~875 records/s |
| Reads during rebuild | 1,147 | 1,213 |
| Read errors during rebuild | 0 | 0 |
| Swap | `projection_a` -> `projection_b` | `projection_a` -> `projection_b` |
| Projection consistent after swap | yes | yes |

**Headline:** append-only pipeline at 10,000 reports/min, p99 16.5–33.5 ms;
rebuild from zero in 11.5–12.1 s with a blue-green swap; 100% duplicate
suppression at 1% injection.

The full machine-readable run is in [`results.json`](results.json); the
human-readable version is [`RESULTS.md`](RESULTS.md).

## 6. Trade-offs

**Batch size vs latency (measured).** The first benchmark flushed every 100
records. At 10k/min that is a ~600 ms queueing window: p99 611 ms. Flushing every
100 ms (Run B/C) cut p99 to 16.5–33.5 ms with the same 177 records/s and the same
duplicate suppression. The cost is ~600 Kafka transactions per minute instead of
~100. The measurement is in the table above; it is the clearest example in this
repo of a latency/throughput knob being a correctness-adjacent decision.

**Consumer dedup vs storage.** The dedup ledger stores one row per unique event:
10,511 rows for 10,511 events in the committed run. The TTL is 7 days, matching
Kafka retention. A longer window is safer for late replays and longer rebuilds
but costs storage and index size; a shorter window is cheaper but can re-apply an
old event. The alternative — a compacted dedup topic — removes the Postgres row
cost but adds another stateful system. I chose the simple table because it shares
the transaction with the audit and read-model writes.

**Blue-green vs in-place.** A rebuild takes 11.5–12.1 s for 10.6k records and
needs two copies of the 6,329-row read model. In-place replay would avoid the
second copy but exposes partial state to readers and makes rollback a manual
repair. The blue-green swap is slower and uses more disk; that is the price of
"readers never see a half-built projection". The reader loop proved 1,213
successful reads with zero errors during the rebuild.

**Postgres vs a stream processor / search index.** Postgres gives transactional
dedup, audit and read-model writes in one place, plus SQL for the audit queries.
The advisory lock serialises writes, which caps write parallelism. At higher
throughput the next step is a partitioned read model or a dedicated store; the
log and contracts stay the same.

**Avro + Registry vs JSON.** The registry adds an operational dependency, but it
is what makes BACKWARD compatibility enforceable and gives the decoder a schema
id to resolve. The v1 → v2 `status` default and the 969 upcast events in the
bench exercise the path. JSON would have been simpler to start and harder to
govern.

**Single partition.** One partition keeps ordering and the rebuild simple: the
rebuild consumes partition 0. It also caps consumer parallelism. A multi-
partition rebuild (per-partition watermarks, a swap only when every partition is
caught up) is the next correctness milestone.

**DLQ raw payload.** The DLQ preserves the original bytes for debugging, which is
right for synthetic data and wrong for real PHI. A production deployment must
encrypt and restrict the DLQ, or redact before writing it.

**Exactly-once scope.** The read model is transactional. External side effects
(email, downstream APIs) are not covered; use an outbox or an idempotent
downstream. DLQ writes are at-least-once.

**Offset lag is not the SLO.** A trailing Kafka transaction control marker leaves
a permanent offset lag of 1 even when every data record is projected. The
runbook and alerts use seconds of projection lag, not the raw offset.

**Cross-project reuse.** The optional `POST /v1/events` gate calls the sibling
[Throttle](../throttle/) admission API. That is the concrete cross-link: the
ledger owns correctness and replay, Throttle owns admission and distributed
locking.

## 7. What's Next

- **Multi-partition rebuild.** Consume every partition, track per-partition
  watermarks, and swap only when all partitions are caught up. The current
  implementation is single-partition by design.
- **Dedup window automation.** Tie `LEDGER_DEDUP_TTL` to topic retention
  programmatically, or move the dedup ledger to a compacted topic keyed by
  `eventId`.
- **Production hardening.** TLS/SASL for Kafka, TLS for Postgres and the
  registry, KMS-backed field encryption, authn/authz on the API, restricted DLQ
  access, audit-log export, and a real on-call rotation.
- **CI.** Bring up Kafka/Schema Registry/Postgres in CI, run the integration and
  failure-injection suite, and run a short bench smoke test to catch latency
  regressions.
- **Observability.** Grafana dashboard for p50/p95/p99, projection lag, DLQ rate,
  rebuild duration and dedup suppression; alert rules from [`RUNBOOK.md`](RUNBOOK.md).
- **Demo video.** The 3–5 minute script is in [`DEMO.md`](DEMO.md); recording is
  the remaining gate item.

## Production gate (A.7)

- [x] `REBUILD.md` runbook exists and was followed once; rebuild time recorded
      (12.14 s for 10,627 records, 1,213 reads, 0 errors).
- [x] Failure-injection suite committed: duplicate, malformed, schema-mismatch,
      consumer-crash (`TestConsumerCrashRecovery`).
- [x] README headline with measured numbers: 10,000 reports/min, p99 16.5–33.5
      ms, rebuild 11.5–12.1 s, 100% duplicate suppression.
- [x] `make bench` reproduces `RESULTS.md` on a fresh clone (60 s run).
- [ ] Demo video (script ready).

## Supporting files

- [`EVENTS.md`](EVENTS.md) — envelope, Avro contracts, evolution, redaction, wire format.
- [`IDEMPOTENCY.md`](IDEMPOTENCY.md) — EOS v2 research notes, consumer dedup, TTL trade-off, failure results.
- [`REBUILD.md`](REBUILD.md) — blue-green runbook and the recorded run.
- [`RUNBOOK.md`](RUNBOOK.md) — alerts, SLOs, common failures, rollback, on-call checklist.
- [`DEMO.md`](DEMO.md) — 3–5 minute demo script.
- [`RESULTS.md`](RESULTS.md) / [`results.json`](results.json) — reproducible benchmark output.
- [`.env.example`](.env.example) — configuration, no secrets.
