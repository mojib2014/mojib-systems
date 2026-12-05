# mojib-systems

Systems I build to make correctness and observability measurable under constraints most portfolio projects ignore. Each project exists to produce reproducible numbers, failure-mode evidence, and concrete trade-off decisions — not to showcase a framework.

## Projects

| # | Project | Signal | Status | Gate |
|---|---------|--------|--------|------|
| 1 | [Throttle](throttle/) — rate limiter + distributed lock | Hardest correctness numbers | Phase 1 complete (demo video pending) | A.6 |
| 2 | [Clinical Trial Event Ledger](clinical-ledger/) — regulated event-sourced pipeline | Differentiated domain credibility | Phase 2 complete (demo video pending) | A.7 |
| 3 | Hybrid Retrieval Sidecar — eval-driven search | Long-term-impact judgment | Planned | A.3 |
| 4 | Strangler Migration — decision log (optional) | LP goldmine | Deferred | A.4 |

Build order is deliberate: do not start project *n+1* until project *n* passes its production gate.

## Committed evidence

- **Throttle:** sustained 10,000 RPS at p50 0.66 ms / p95 1.08 ms / p99 1.80 ms; exact sliding-window log 50/50 under 64 workers; check-then-act negative control +28% over-admission. See [`throttle/RESULTS.md`](throttle/RESULTS.md).
- **Clinical Trial Event Ledger:** 10,000 reports/min (10,627 records incl. 1% duplicates) at p99 16.5–33.5 ms; blue-green rebuild from zero in 11.5–12.1 s; 116/116 duplicate records suppressed; 1,213 reads during rebuild with 0 errors. See [`clinical-ledger/RESULTS.md`](clinical-ledger/RESULTS.md).

## Conventions

- Every project README follows [`README-TEMPLATE.md`](README-TEMPLATE.md): problem → constraints → architecture → bench/eval method → numbers → trade-offs → what's next.
- Every committed number is reproducible with the project-local `make bench` on a fresh clone (`make -C throttle bench`, `make -C clinical-ledger bench`). Literature figures are cited as reproduction targets, never copied in as our results.
- `RESULTS.md` records hardware, command, run count, and run-to-run variance.
- No secrets committed. Use `.env.example`.
- Cross-link at least one sibling project. The ledger's optional ingest gate calls Throttle's admission API.

## Local prerequisites

- Go 1.26+ (projects 1–2)
- Docker (Redis for Throttle; Kafka, Schema Registry and Postgres for the ledger)
- `make`
- Python 3.12+ (project 3), Node 20+ (project 4)

## Quick start (Throttle)

```sh
docker compose up -d          # limiter Redis + three Redlock nodes
make -C throttle test         # unit + integration tests
make -C throttle bench        # reproducible benchmark run -> throttle/RESULTS.md
make -C throttle run          # HTTP :8080, gRPC :9090
```

## Quick start (Clinical Trial Event Ledger)

```sh
docker compose up -d              # Kafka, Schema Registry, Postgres (and Redis)
make -C clinical-ledger init      # schemas, topics, tables
make -C clinical-ledger serve     # projector + API :8090
# in another terminal:
make -C clinical-ledger produce   # 500 synthetic reports
make -C clinical-ledger inject    # duplicate + malformed + schema-mismatch
make -C clinical-ledger rebuild   # blue-green rebuild and swap
make -C clinical-ledger bench     # 60s, 10k/min -> clinical-ledger/RESULTS.md
```

See [`clinical-ledger/README.md`](clinical-ledger/README.md) for the failure-mode table, the measured negative result on producer batching, and the rebuild runbook.

## Decision records

See [`DECISIONS.md`](DECISIONS.md) for repo topology, language choices, benchmark policy, and lock strategy.

## Interview extraction

See [`LP-STORIES.md`](LP-STORIES.md). Stories are captured during the build; extraction into STAR format happens at the end.
