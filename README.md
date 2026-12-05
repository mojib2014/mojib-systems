# mojib-systems

Systems I build to make correctness and observability measurable under constraints most portfolio projects ignore. Each project exists to produce reproducible numbers, failure-mode evidence, and concrete trade-off decisions — not to showcase a framework.

## Projects

| # | Project | Signal | Status | Gate |
|---|---------|--------|--------|------|
| 1 | [Throttle](throttle/) — rate limiter + distributed lock | Hardest correctness numbers | Phase 1 complete (demo video pending) | A.6 |
| 2 | Clinical Trial Event Ledger — regulated event-sourced pipeline | Differentiated domain credibility | Planned | A.7 |
| 3 | Hybrid Retrieval Sidecar — eval-driven search | Long-term-impact judgment | Planned | A.3 |
| 4 | Strangler Migration — decision log (optional) | LP goldmine | Deferred | A.4 |

Build order is deliberate: do not start project *n+1* until project *n* passes its production gate.

## Conventions

- Every project README follows [`README-TEMPLATE.md`](README-TEMPLATE.md): problem → constraints → architecture → bench/eval method → numbers → trade-offs → what's next.
- Every committed number is reproducible with `make bench` on a fresh clone. Literature figures are cited as reproduction targets, never copied in as our results.
- `RESULTS.md` records hardware, command, run count, and run-to-run variance.
- No secrets committed. Use `.env.example`.
- Cross-link at least one sibling project.

## Local prerequisites

- Go 1.26+ (projects 1–2)
- Docker (real Redis for benchmarks and chaos tests)
- `make`
- Python 3.12+ (project 3), Node 20+ (project 4)

## Quick start (Throttle)

```sh
docker compose up -d          # limiter Redis + three Redlock nodes
make -C throttle test         # unit + integration tests
make -C throttle bench        # reproducible benchmark run -> throttle/RESULTS.md
make -C throttle run          # HTTP :8080, gRPC :9090
```

## Decision records

See [`DECISIONS.md`](DECISIONS.md) for repo topology, language choices, benchmark policy, and lock strategy.

## Interview extraction

See [`LP-STORIES.md`](LP-STORIES.md). Stories are captured during the build; extraction into STAR format happens at the end.
