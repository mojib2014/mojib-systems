# Blue-green rebuild runbook

Kafka is the source of truth; `event_log` is an immutable audit copy. The read
models are disposable. A rebuild replays the committed Kafka log from offset 0
into the inactive projection, catches up to the live tail, then atomically swaps
the reader pointer. Readers never see a partially rebuilt table.

This runbook was followed once on the committed benchmark; the recorded run is at
the bottom.

## Preconditions

- [ ] Kafka, Schema Registry and Postgres are healthy (`make up`, `make logs`).
- [ ] The live projector is running (`make serve`) so the rebuild has a live
      watermark to catch up to. If it is stopped, the rebuild uses the last
      committed watermark and a quiet-period check.
- [ ] No schema change is in flight. The registry is at BACKWARD compatibility;
      a rebuild decodes every historical schema version.
- [ ] There is disk space for two copies of the read model. The benchmark's
      6,329-row projection is tiny; a production table may not be.
- [ ] The target projection is inactive. `ledger rebuild` picks the inactive
      schema automatically.
- [ ] The topic has one partition. `internal/rebuild` currently consumes
      partition 0; extend it before increasing the partition count.

## Procedure

1. **Capture the before state.**

   ```sh
   curl -s localhost:8090/v1/projection | jq
   docker compose exec -T postgres psql -U trial -d trial -c \
     "select active_schema,last_offset from projection_state;
      select count(*) from projection_a.adverse_events;
      select count(*) from projection_b.adverse_events;"
   ```

   Record the active schema, last offset and row counts.

2. **Start the rebuild.**

   ```sh
   make rebuild
   # or, from the repo root:
   go run ./clinical-ledger/cmd/ledger rebuild
   ```

   Expected log lines:

   ```text
   rebuild started from=projection_a to=projection_b
   rebuild swapped  from=projection_a to=projection_b events=... duration=...
   ```

   While it runs, `ledger_rebuild_in_progress` is 1 and
   `ledger_rebuild_events_total` tracks replayed records. The live projector
   keeps writing to the active schema; readers keep querying it.

3. **Verify the swap.**

   ```sh
   curl -s localhost:8090/v1/projection | jq
   curl -s 'localhost:8090/v1/adverse-events?limit=5' | jq
   docker compose exec -T postgres psql -U trial -d trial -c \
     "select active_schema,last_offset from projection_state;
      select count(*) from projection_a.adverse_events;
      select count(*) from projection_b.adverse_events;"
   ```

   The active schema must be the target, and the two row counts must match.

4. **Record the run.** Add the date, event count, duration, final offset and any
   read errors to the table below.

5. **Clean up.** Nothing to clean up: the old projection stays in place as the
   rollback target.

## How the rebuild decides it is caught up

Kafka's log-end offset includes transaction control markers. `read_committed`
consumers never receive those markers, so waiting for `endOffset - 1` can wait
forever. The rebuild instead:

1. consumes every data record from offset 0 into the inactive schema;
2. compares its last data offset with the live projection's
   `projection_state.last_offset`;
3. waits for a short quiet period after the last replayed record;
4. calls `SwapProjection` under the projection advisory lock.

`SwapProjection` refuses to swap if the live offset has moved past the rebuild
(`ErrNotCaughtUp`). The next poll catches up and tries again.

## Rollback

The old projection is intact, so there are two safe paths:

- **Bad new projection:** run `make rebuild` again. It targets the now-inactive
  old schema, replays from 0 and swaps back.
- **Bad binary/config:** deploy the previous version. The log and schemas are
  backward compatible, and the read model can be rebuilt from offset 0.

Do **not** edit `projection_a`/`projection_b` by hand. Do **not** swap the
pointer with SQL; the advisory lock and the catch-up check are what make the
swap safe.

## Failure modes

| Symptom | Likely cause | Action |
|---|---|---|
| Rebuild never swaps | Live projector is still advancing; rebuild has not caught up | Check `projection_state.last_offset` and the rebuild log; let it catch up. |
| `ErrNotCaughtUp` | Live writes arrived during the swap window | Retry; the rebuild loops until it is caught up. |
| Rebuild decodes a historical event incorrectly | Missing upcaster or incompatible schema | Fix the upcaster/schema; the old projection is still active, so readers are unaffected. |
| Disk full | Two read models plus WAL | Free space or pause writes; the old projection is still serving. |
| Rebuild OOM / slow | Batch too large or a pathological table | Lower `LEDGER_REBUILD_BATCH`; the old projection is still serving. |
| Multiple partitions | Rebuild only consumes partition 0 | Extend the rebuild to all partitions before scaling the topic. |

## Recorded run

| Field | Value |
|---|---|
| Date | 2026-12-05 |
| Command | `make bench` (runs the same `rebuild` package after the 60s load) |
| Database | `trial_bench` |
| Topic | `clinical.bench.events.1796494030514474000` |
| Records replayed | 10,627 |
| Read-model rows | 6,329 |
| Duration | **12.14 s** (second final run; first final run 11.50 s) |
| Schema swap | `projection_a` -> `projection_b` |
| Final offset | 11,225 |
| Reads during rebuild | 1,213 |
| Read errors during rebuild | 0 |
| Projection consistent after swap | true |

The reader loop queried the active pointer and listed events every 10 ms during
the rebuild. It completed 1,213 successful reads with zero errors, which is the
replay-isolation evidence: the live path never saw a partial projection.

The rebuild throughput was ~875 records/s (10,627 / 12.14 s). The bottleneck is
the per-row upsert in Postgres, not Kafka consumption. The next step is a
set-based upsert or a partitioned read model.
