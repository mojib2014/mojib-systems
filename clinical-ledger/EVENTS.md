# Event contracts

Every record in `clinical.events` is a Confluent-framed Avro payload. The
envelope is shared by every event type; the payload carries the domain fields.
Schemas live in [`schemas/`](schemas/) and are registered under
`clinical.AdverseEventReported-value` and
`clinical.AdverseEventSeverityChanged-value` with **BACKWARD** compatibility.

## Envelope

| Field | Type | Meaning |
|---|---|---|
| `eventId` | string (UUID) | Idempotency key. The consumer dedups on this value, not on the Kafka offset. |
| `eventType` | string | `AdverseEventReported` or `AdverseEventSeverityChanged`. |
| `schemaVersion` | int | Writer schema version (`2` for reports, `1` for severity changes). |
| `aggregateId` | string | `trial/{trialId}/subject/{subjectId}`. Also the Kafka key, so one subject's events stay ordered. |
| `occurredAt` | timestamp-millis (UTC) | When the clinical event happened. Used for end-to-end latency. |
| `correlationId` | string (UUID) | Ties a workflow together. |
| `causationId` | string (UUID, optional) | The event that caused this one. Severity changes point at the report. |
| `actor` | string | Who caused the write (`system:synthetic-generator`, a user, a service). |

The full envelope is repeated inside the Avro payload, so a record is
self-describing even if the Kafka headers are lost.

## Event types

### `AdverseEventReported` v2

```json
{
  "eventId": "5acc0a58-1e48-44e7-b762-7e9c5ec0e880",
  "eventType": "AdverseEventReported",
  "schemaVersion": 2,
  "aggregateId": "trial/TRIAL-004/subject/SUBJ-0930",
  "occurredAt": "2026-12-05T12:49:55.974Z",
  "correlationId": "ac5078ad-cb3f-450b-a4ff-2a72bdd29991",
  "causationId": "",
  "actor": "system:synthetic-generator",
  "trialId": "TRIAL-004",
  "subjectId": "SUBJ-0930",
  "term": "Pyrexia",
  "severity": "moderate",
  "status": "open",
  "onsetDate": "2026-12-03",
  "reporter": "site-14",
  "notes": "Synthetic chart note. SSN 000-00-1234 (test data only)."
}
```

### `AdverseEventSeverityChanged` v1

```json
{
  "eventId": "a1f2...",
  "eventType": "AdverseEventSeverityChanged",
  "schemaVersion": 1,
  "aggregateId": "trial/TRIAL-004/subject/SUBJ-0930",
  "occurredAt": "2026-12-05T13:02:00.000Z",
  "correlationId": "ac5078ad-cb3f-450b-a4ff-2a72bdd29991",
  "causationId": "5acc0a58-1e48-44e7-b762-7e9c5ec0e880",
  "actor": "system:synthetic-generator",
  "previousSeverity": "moderate",
  "newSeverity": "severe",
  "reason": "new lab result"
}
```

Severity changes update the existing read-model row; they do not create a new
aggregate. The projection increments `version` and stores the latest
`lastEventId`.

## Validation

Rejected records go to `clinical.events.dlq` with headers explaining the
failure (`error`, `original-topic`, `original-partition`, `original-offset`,
`failed-at`).

| Rule | Values |
|---|---|
| `severity` / `newSeverity` | `mild`, `moderate`, `severe`, `life-threatening` |
| `status` | `open`, `closed` |
| `onsetDate` | `YYYY-MM-DD` |
| `aggregateId` | exactly `trial/{trialId}/subject/{subjectId}` |
| `eventType` | one of the two known types |
| wire format | Confluent magic byte `0x00` + known schema id |

The projector validates before indexing. Invalid payloads are never written to
`event_log`, so the audit log contains only accepted events.

## Schema evolution

`AdverseEventReported` v1 did not have `status`. v2 adds it as an optional field
with default `"open"`:

```json
{ "name": "status", "type": "string", "default": "open" }
```

BACKWARD compatibility means a v2 reader can read v1 data. The decoder selects
the writer schema by the schema id in the wire header, then runs an upcaster:

```text
v1 payload -> { ..., "status": "open" } -> current event.Reported
```

Old events stay readable forever; no rewrite is required. The producer registers
v1 first, then v2, and `PrepareSchemas` asserts the registry accepts the
evolution. `internal/event/upcast_test.go` covers the v1 default, and
`internal/schemareg` tests the compatibility check. The bench injects ~10% v1
reports (969 of 10,000 in the committed run) to keep the path exercised.

When adding a field in the future:

1. Add it with a default (or as a union with `null`).
2. Keep the subject at BACKWARD compatibility and register the new version.
3. Add an upcaster for older versions.
4. Rebuild the read models from offset 0; the log is the source of truth.

## PHI redaction

`notes` is the only free-text field. Before the event is indexed or logged,
`internal/event/redact.go` removes:

- email addresses
- phone numbers
- medical record numbers (`MRN: ...`, `SYNTH-...`)
- US Social Security numbers

The read model and API expose `notesRedacted`, never the raw note. The raw
payload stays in `event_log.payload` for audit; it is synthetic in this project.
The DLQ intentionally preserves the original bytes for debugging, so in a real
deployment the DLQ must be encrypted and access-controlled.

**This project uses synthetic data only. It demonstrates HIPAA-aligned patterns;
it is not HIPAA certified.**

## Wire format and Kafka layout

```text
byte 0      magic 0x00
bytes 1..4  big-endian schema id
bytes 5..   Avro binary payload (writer schema from the registry)
```

- **Topic:** `clinical.events` (1 partition in this project).
- **Key:** `aggregateId`; all events for one subject are ordered.
- **Headers:** `eventType` for cheap filtering and debugging.
- **DLQ:** `clinical.events.dlq`, retention 14 days.
- **Isolation:** producer and consumer use `read_committed`; consumers only see
  committed transactions up to the Last Stable Offset.

## Registering and inspecting

```sh
make init                       # registers v1, v2 and severity-change schemas
curl -s localhost:8081/subjects | jq
curl -s localhost:8081/subjects/clinical.AdverseEventReported-value/versions | jq
curl -s localhost:8081/schemas/ids/2 | jq
```

`ledger init` is idempotent: existing schemas return their ids, and the topic
creation ignores `TopicAlreadyExists`.
