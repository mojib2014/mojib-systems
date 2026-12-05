# <Project Name>

> One-line headline with a real, reproducible number. Example:
> "Append-only pipeline at 10k events/min, p99 42ms; rebuild from zero in 38s with a blue-green swap."

Every project README in this monorepo MUST use the seven sections below, in this order. No section may be omitted. "Installation" and "Usage" are welcome as subsections, never as replacements for these sections.

## 1. Problem

What correctness or scale problem exists, who experiences it, and why the naive approach fails. State the target signal (numbers with methodology, ownership, failure modes, cost, trade-offs).

## 2. Constraints

The non-negotiables that shaped the design: correctness invariants, latency/throughput SLOs, budget, compliance framing, team/time limits. Call out what is explicitly out of scope.

## 3. Architecture

A diagram (Mermaid is fine) plus a short walkthrough of each component and the data/control path. Include the failure boundary: what happens when each dependency dies.

## 4. Eval / Bench Method

Exactly how numbers were produced: hardware, OS, load generator, dataset, concurrency, warmup, run count, and variance. A reader must be able to reproduce it with `make bench` on a fresh clone. No screenshots, no hand-entered numbers.

## 5. Numbers

The benchmark/eval table. Report p50/p95/p99 honestly, including bad runs. Include the negative control and the run-to-run variance.

## 6. Trade-offs

Why this design over the alternatives. Include at least one measured negative result and the decision it drove. This section is where interview signal lives.

## 7. What's Next

Known gaps, the next correctness/scale milestone, and what would make this production-ready beyond the current gate.

---

### Supporting files (also required per project)

- `RESULTS.md` — reproducible via `make bench` on a fresh clone
- `RUNBOOK.md` — alerts, rollback, rebuild/restart, on-call actions
- `.env.example` — no secrets committed
- Failure-mode table
- Cross-link to at least one sibling project
- Demo video (3–5 min)
- CI: tests + lint + benchmark smoke test
