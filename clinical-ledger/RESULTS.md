# Clinical Trial Event Ledger — Benchmark Results

Synthetic data only. This is a portfolio project and is **not** HIPAA certified.

Generated: `2026-12-05T18:07:10Z`

## Run

| Metric | Value |
|---|---|
| Target | 10000 reports/min for 1m0s |
| Database | `trial_bench` |
| Topic | `clinical.bench.events.1796494030514474000` |
| Reports produced | 10000 |
| Records produced | 10627 |
| Duplicate records injected | 116 |
| Duplicate records suppressed | 116 |
| v1 reports (upcast to status=open) | 969 |
| Severity-change events | 511 |
| Produce duration | 1m0.007s |
| Ingest rate | 177.1 records/s (9999 reports/min) |
| Unique events applied | 10511 |
| Dedup rows | 10511 |
| Active projection rows | 6329 |
| Projection catch-up wait | 225ms |

## End-to-end latency

Measured from `occurred_at` to `projected_at` in the audit log.

| p50 | p95 | p99 | max |
|---|---|---|---|
| 9.05 ms | 13.35 ms | 16.49 ms | 56.43 ms |

## Blue-green rebuild

| Metric | Value |
|---|---|
| Rebuild duration | 12.143s |
| Records replayed | 10627 |
| Schema swap | `projection_a` -> `projection_b` |
| Final offset | 11225 |
| Reads during rebuild | 1213 |
| Read errors during rebuild | 0 |
| Projection consistent after swap | true |
| Active schema after swap | `projection_b` |

A consumer-group offset lag of 1 per trailing Kafka transaction control marker is normal: `read_committed` consumers never receive those markers. The second-based projection lag is the operational signal.
