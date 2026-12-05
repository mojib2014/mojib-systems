# Operations runbook

Service: clinical-trial event ledger (projector + HTTP read API).
Scope: single-region local Docker stack (Kafka, Schema Registry, Postgres).
Data: synthetic only. This is **not** a HIPAA-certified deployment.

## SLOs

| Signal | Target | Current evidence |
|---|---|---|
| End-to-end projection latency | p99 < 100 ms | p99 16.5–33.5 ms over two final runs |
| Projection lag | < 5 s | catch-up wait 225 ms after 10k events |
| Duplicate suppression | 100% at 1% injection | 116/116 in every committed run |
| Invalid/DLQ rate | 0 in steady state | 0 outside the failure injections |
| Availability | `/healthz` and `/readyz` return 200 | local stack |

## Alerts

| Alert | Expression | Severity | First action |
|---|---|---|---|
| Projection lag high | `ledger_projection_lag_seconds > 5` for 5m | warning | Check consumer group and Postgres; see "Projection behind". |
| Projection lag critical | `ledger_projection_lag_seconds > 30` for 2m | critical | Page; check Kafka/consumer/DB; prepare rebuild. |
| Invalid events | `increase(ledger_events_invalid_total[5m]) > 0` | warning | Inspect the DLQ; fix producer or schema. |
| DLQ growth | `increase(ledger_dlq_produced_total[5m]) > 0` | warning | Inspect DLQ headers; replay or discard. |
| Producer transaction failures | `increase(ledger_producer_transaction_failures_total[5m]) > 0` | critical | Check Kafka/coordinator; producer retries. |
| Rebuild stuck | `ledger_rebuild_in_progress == 1` for 15m | warning | Check live offset and rebuild logs. |
| Rebuild slow | `ledger_rebuild_duration_seconds > 60` | warning | Check DB load and batch size. |
| E2E latency | `histogram_quantile(0.99, rate(ledger_e2e_latency_seconds_bucket[5m])) > 0.1` | warning | Check consumer/DB; compare with the bench. |
| Service down | `up == 0` or `/healthz` probe fails | critical | Restart the process; check dependencies. |

Do **not** page on `ledger_projection_offset_lag == 1`. Kafka transaction
control markers occupy offsets but are not delivered to `read_committed`
consumers, so a trailing marker leaves a permanent offset lag of 1. Use
`ledger_projection_lag_seconds` as the operational signal.

## Health checks

```sh
curl -s localhost:8090/healthz        # process liveness
curl -s localhost:8090/readyz         # Kafka + Postgres reachable
curl -s localhost:8090/v1/projection  # active schema, counts, lag
curl -s localhost:8090/metrics | grep '^ledger_'
```

`/v1/projection` is the fastest way to see whether the reader pointer and the
watermark make sense:

```json
{"activeSchema":"projection_b","counts":{"eventLog":10511,"processedEvents":10511,
 "projectionA":6329,"projectionB":6329},"lastOffset":11225,"projectionLagSeconds":0.2}
```

`projectionA` and `projectionB` should match after a rebuild. During normal live
writes only the active schema grows.

## Common failures

### Kafka unreachable

- **Symptoms:** `/readyz` fails, producer transaction failures, consumer fetch
  errors, projection lag grows.
- **Check:** `docker compose ps`, `docker compose logs kafka`, broker disk.
- **Action:** restart Kafka; the producer retries and the consumer resumes from
  its committed offset. No events are lost if the log is intact. If the broker
  lost data, restore Kafka from its volume backup. The Postgres `event_log` is an
  audit copy for forensics, but the rebuild path reads Kafka; the read model is
  rebuilt from the restored log.

### Schema Registry unreachable

- **Symptoms:** `ledger init`/`serve` fails at `PrepareSchemas` or
  `WaitReady`; producers cannot encode.
- **Check:** `curl localhost:8081/subjects`, `docker compose logs schema-registry`.
- **Action:** restart the registry. Schemas are durable in its backing store.
  Do not delete the registry state: historical events would become undecodable.

### Postgres unreachable or slow

- **Symptoms:** projector retries, API 500s, lag grows, rebuild slow.
- **Check:** `docker compose logs postgres`, connection count, disk, long
  transactions.
- **Action:** restore Postgres. The consumer retries from its committed offset;
  the dedup + audit + read-model transaction is atomic. If the read model is
  corrupt, rebuild.

### Projection behind

1. Check `ledger_projection_lag_seconds` and the consumer group:
   ```sh
   docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
     --bootstrap-server localhost:9092 --describe --group clinical-ledger-projector
   ```
2. Check for a poison message in the DLQ; the projector routes invalid records
   and continues.
3. Check Postgres latency and locks:
   ```sql
   select pid, state, wait_event_type, wait_event, query
   from pg_stat_activity where datname = 'trial';
   ```
4. If the consumer is healthy but far behind, let it catch up. If it is stuck,
   restart `make serve`; it resumes from the committed offset.
5. If the projection is permanently wrong, run the blue-green rebuild
   (`REBUILD.md`).

### DLQ growth

The DLQ headers carry the cause and the original location:

```sh
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic clinical.events.dlq \
  --from-beginning --max-messages 5 --property print.headers=true
```

- Malformed/schema mismatch: fix the producer or register a compatible schema.
- Poison event: discard it after recording the incident; it is not in the audit
  log.
- Replay: decode with the historical schema, fix, and produce a new event with
  a new `eventId` (do not reuse the old id; the dedup may suppress it).

### Duplicate not suppressed

1. Confirm the two records share the same `eventId`.
2. Check `processed_events` for that id.
3. Check `LEDGER_DEDUP_TTL` and the row's `processed_at`. An event older than the
   TTL can be applied again.
4. If the read model is already wrong, rebuild from the log.

### Rebuild stuck

See [`REBUILD.md`](REBUILD.md). Quick checks:

- Is the live projector advancing? The rebuild waits for the live watermark.
- Is the topic multi-partition? The current rebuild consumes partition 0 only.
- Is the inactive schema locked or out of disk?

### PHI leak

This project uses synthetic data, but the control is the same:

1. Stop the process and preserve evidence.
2. Rotate/restrict the affected logs and DLQ.
3. Fix the redaction regex; add a regression test in `internal/event`.
4. Re-scan `event_log.payload` and the DLQ for the leaked pattern.
5. If this were real PHI, follow the organization's incident process; this repo
   cannot make a compliance determination.

## Rollback

| Layer | Rollback |
|---|---|
| Binary | Deploy the previous build. The log and Avro schemas are backward compatible. |
| Schema | Do not deploy an incompatible schema. The registry rejects it under BACKWARD; use a new version with a default. |
| Projection | Run `make rebuild` again to replay into the old schema and swap back. |
| Data | The Kafka log is the source of truth; rebuild the read model. There is no in-place mutation to undo. |

## On-call checklist

1. `/healthz`, `/readyz`, `/v1/projection`, `/metrics`.
2. `docker compose ps`; check Kafka, Schema Registry, Postgres.
3. Consumer group lag and DLQ count.
4. Recent projector logs; look for `projector retry`, `event rejected to dlq`,
   `rebuild started/swapped`.
5. If lag > 5s: follow "Projection behind".
6. If invalid/DLQ > 0: follow "DLQ growth".
7. If the projection is wrong: follow `REBUILD.md`.
8. Record the timeline, the active schema, the last offset and the counts.

## Security and compliance

- Synthetic data only. The repo never claims HIPAA compliance.
- PHI-like patterns are redacted before indexing and logging; the API exposes
  `notesRedacted`.
- The raw payload is retained in `event_log.payload` for audit. The DLQ retains
  raw bytes for debugging. In production, encrypt both, restrict access and set
  retention.
- No secrets are committed. Use `.env.example` and a secret manager.
- Production hardening: TLS/SASL for Kafka, TLS for Postgres and the registry,
  KMS-backed field encryption, network policies, authn/authz on the API, audit
  log export, and a real on-call rotation.

## Command reference

```sh
make up                 # Kafka + Schema Registry + Postgres
make init               # schemas, topics, tables
make serve              # projector + API :8090
make produce            # 500 synthetic reports
make inject             # duplicate + malformed + schema-mismatch
make rebuild            # blue-green rebuild and swap
make bench              # 60s, 10k/min, writes RESULTS.md + results.json
make test               # unit tests
make test-integration   # Postgres/Kafka tests with -race
make reset              # truncate the local demo projections
```
