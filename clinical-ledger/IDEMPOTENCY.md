# Exactly-once: what Kafka gives you and what it does not

The short version: Kafka EOS v2 makes the **producer → broker → committed log**
path idempotent. It does not make the **consumer → read model** path idempotent.
This project implements both layers and measures the second one.

## 1. Kafka EOS v2

The transactional producer is configured with a `TransactionalID`, `acks=all`
and franz-go's default idempotence:

```go
kgo.TransactionalID(txID)
kgo.RequiredAcks(kgo.AllISRAcks())
```

EOS v2 coordinates three mechanisms:

| Mechanism | What it does |
|---|---|
| Idempotent producer | The broker assigns a producer id (PID) and epoch. Every batch carries a sequence number; the broker deduplicates the last five batches per partition. Retries do not duplicate records. |
| Transaction coordinator | A broker owns `__transaction_state` for each transactional id and drives `BeginTransaction` / `EndTransaction`. |
| Two-phase commit markers | The coordinator writes prepare/commit (or abort) control records into the partitions. |

Consumers using `read_committed` only advance to the **Last Stable Offset
(LSO)**: the offset before the first open transaction. Aborted records are
skipped. The projector uses `kgo.FetchIsolationLevel(kgo.ReadCommitted())`.

Control markers are not delivered to consumers, but they do consume log offsets.
This is why a consumer-group offset lag can show `1` per trailing marker even
when every data record has been processed. The operational signal is
`ledger_projection_lag_seconds`, not the raw offset lag.

## 2. Why producer idempotence is not enough

Producer idempotence covers producer retries to the broker. It does not cover:

- a consumer that crashes after applying a batch but before committing its offset;
- a rebalance that redelivers records to another consumer;
- a replay/rebuild that starts from offset 0;
- a producer process that restarts and re-emits an event with the same business identity.

Those are consumer-side problems. The consumer needs its own idempotency key and
its own durable record of what it has already applied.

## 3. Consumer dedup

The dedup ledger is a table in the same Postgres database as the read models:

```sql
CREATE TABLE processed_events (
    event_id     TEXT PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX processed_events_processed_at_idx ON processed_events (processed_at);
```

For each batch, `ApplyBatch` opens one transaction, takes the projection
advisory lock, and for every event:

1. `INSERT INTO processed_events (event_id) VALUES ($1) ON CONFLICT DO NOTHING`
2. If the insert affected zero rows, the event is a duplicate: count it and
   skip the audit/read-model writes.
3. Otherwise, insert the immutable `event_log` row, mutate the active
   `projection_a`/`projection_b` row, and advance `projection_state.last_offset`.

The dedup insert, audit row, read-model mutation and watermark all commit
together. There is no window where the event is "half applied". The advisory
lock (`0x4C4544474552`, "LEDGER") serialises live batches and the blue-green
swap, so a rebuild cannot swap while a live batch is mid-flight.

The key is `eventId`, **not** the Kafka offset. Offsets change across topics,
partitions and replays; the business event id does not. This is what makes a
rebalance or a consumer restart safe.

## 4. The dedup window trade-off

`LEDGER_DEDUP_TTL` defaults to `168h` (7 days), matching the topic's
`retention.ms`. A cleanup goroutine runs every five minutes and deletes rows
older than the TTL.

- **Longer window** = safer against late replays and longer rebuilds, but more
  storage and a larger index. The committed run stored 10,511 dedup rows for
  10,511 unique events.
- **Shorter window** = less storage, but an event replayed after the window can
  be applied twice. The log is the source of truth, so the read model would
  drift; a rebuild repairs it.
- **If you need a longer window**, extend `LEDGER_DEDUP_TTL` and the Kafka
  retention together. The two must move as a pair. An alternative is a
  compacted dedup topic keyed by `eventId`, at the cost of another stateful
  system to operate.

The dedup table is intentionally simple. It is not a cache; it is an audit of
"this event has already been applied". Losing it is recoverable by rebuilding
from offset 0.

## 5. Failure injection results

The failure suite is part of the repo:

| Injection | Command / test | Expected and observed |
|---|---|---|
| Duplicate submission | `ledger inject duplicate` | `ledger_events_duplicate_total` increments; no second read-model row. |
| Malformed payload | `ledger inject malformed` | `unknown magic byte`; record goes to the DLQ; `ledger_events_invalid_total` increments. |
| Schema mismatch | `ledger inject schema-mismatch` | Unknown schema id `4`; record goes to the DLQ. |
| Consumer crash | `TestConsumerCrashRecovery` (`LEDGER_INTEGRATION=1`) | Projector stops after 20 committed events, 40 more plus a duplicate are produced while it is down, then the same group restarts. Final `event_log=60`, `processed_events=60`, duplicate suppressed. |

The benchmark injects 1% duplicates. In every committed run, **116 of 116**
duplicate records were suppressed (100%), and the read-model row count was
unchanged. The latency cost is included in the reported p99.

```sh
LEDGER_INTEGRATION=1 go test -run TestConsumerCrashRecovery -v ./internal/projector
```

## 6. What is not exactly-once

- **External side effects.** The read model is transactional; sending an email,
  charging a card or calling a third party is not. Use the outbox pattern or an
  idempotent downstream API.
- **DLQ writes.** `RawProducer` writes to the DLQ at least once. A crash between
  the DLQ produce and the offset commit can produce a duplicate DLQ record.
  Deduplicate on `original-topic/partition/offset` when consuming the DLQ.
- **Producer transaction failures.** A failed transaction is aborted and the
  caller sees an error. The CLI/bench surfaces the error; the record is not
  silently dropped.
- **Dedup expiry.** An event replayed after the TTL is applied again. The
  window is explicit and configurable.

## 7. Verification

```sh
make test-integration          # Postgres + Kafka + Schema Registry, race detector
make bench                     # 1% duplicate injection, 100% suppression
ledger inject duplicate        # live duplicate path
ledger inject malformed        # DLQ path
ledger inject schema-mismatch  # DLQ path
```
