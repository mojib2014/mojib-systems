# 3–5 minute demo script

Synthetic data only. The point is to show the correctness properties, not a UI.

## Setup (before recording)

```sh
# from the repo root
docker compose up -d
cd clinical-ledger
make init
make reset          # clean demo projections (safe on the local trial DB)
```

Terminal 1:

```sh
make serve
```

Terminal 2: keep the read API handy.

```sh
curl -s localhost:8090/healthz
curl -s localhost:8090/v1/projection | jq
```

## Act 1 — append-only ingest + audit (60 s)

Terminal 2:

```sh
make produce
```

Expected: `{"Events":500,"Duplicates":...}` and the projection catches up.

```sh
curl -s 'localhost:8090/v1/adverse-events?limit=2' | jq
```

Point out:

- The API returns `notesRedacted`, never the raw note. Show a redacted SSN,
  email or phone.
- `lastEventId`, `lastOffset`, `version` and `updatedAt` make every row traceable
  to the log.
- `curl -s localhost:8090/v1/projection | jq` shows `eventLog` and
  `processedEvents` equal: one audit row and one dedup row per unique event.

Pick one `eventId` from the list and show its audit row:

```sh
curl -s localhost:8090/v1/events/<eventId> | jq
```

## Act 2 — failure injection (60 s)

```sh
make inject
```

- `inject duplicate`: `ledger_events_duplicate_total` increments; the read model
  does not grow.
- `inject malformed`: the record lands in the DLQ with
  `error=wire format: unknown magic byte`.
- `inject schema-mismatch`: the DLQ shows `unknown eventType` / bogus schema id.

```sh
curl -s localhost:8090/metrics | grep -E 'ledger_(events_duplicate|events_invalid|dlq)'
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic clinical.events.dlq \
  --from-beginning --max-messages 2 --property print.headers=true
```

Talking point: the DLQ is the poison-message control. The consumer commits the
offset after writing the DLQ record; one bad event cannot wedge the projection.

## Act 3 — blue-green rebuild (60 s)

```sh
curl -s localhost:8090/v1/projection | jq '{activeSchema,counts,lastOffset}'
make rebuild
curl -s localhost:8090/v1/projection | jq '{activeSchema,counts,lastOffset}'
```

Point out:

- The active schema flips (`projection_a` -> `projection_b`).
- The old projection is still intact; that is the rollback target.
- The row counts match after the swap.
- Reads were served throughout; the rebuild never wrote to the active schema.
- The bench run records 1,213 reads during the rebuild with 0 errors.

Show the benchmark's rebuild evidence:

```sh
grep -A 12 'Blue-green rebuild' RESULTS.md
```

## Act 4 — the number (60 s)

The full run takes 60 s. Either run it live or show the committed result:

```sh
make bench
# ... 60 s later ...
cat RESULTS.md
```

Headline:

> 10,000 reports/min, p99 16.5–33.5 ms; rebuild from zero in 11.5–12.1 s with a
> blue-green swap; 116/116 duplicate records suppressed at 1% injection.

Point out the pre-fix run in the README: flushing every 100 records made p99
~611 ms. Flushing every 100 ms dropped it to ~33 ms without changing throughput.
That is the measured trade-off, not a claim.

## Close (30 s)

- Append-only Kafka log is the source of truth; read models are disposable.
- EOS v2 covers producer → broker; consumer dedup covers consumer → read model.
- Blue-green rebuild is the safe replay; in-place replay is almost always wrong.
- PHI-like data is redacted before indexing; this is HIPAA-aligned design, not
  HIPAA compliance.
- Known gaps: single-partition rebuild, dedup TTL vs retention, DLQ raw payload,
  no auth/multi-region.

## Reset between takes

```sh
make reset
# optional: clear the demo topic
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --delete --topic clinical.events
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --delete --topic clinical.events.dlq
make init
```
