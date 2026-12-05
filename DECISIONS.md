# Architecture Decision Records

## ADR-0001: Monorepo for the four portfolio systems

- **Status:** Accepted (2026-12-05)
- **Context:** The plan requires four systems that must cross-link, share a benchmark convention, and inherit one credibility template. Separate repos would duplicate CI and make cross-linking rot.
- **Decision:** One Git repo, `mojib-systems`, with one directory per project. Each project remains independently buildable and deployable. Each project's README is self-contained.
- **Consequences:** Simpler cross-linking and one push to GitHub. Project-level `Makefile` targets keep builds isolated. If a project later needs its own release cadence it can be split with `git filter-repo`.

## ADR-0002: Go for Projects 1–2, TypeScript/Python for 3–4

- **Status:** Accepted (2026-12-05)
- **Context:** Projects 1–2 are concurrency- and correctness-heavy. Credible p99 numbers and race-free primitives matter more than framework familiarity. Projects 3–4 are retrieval/eval and migration tooling, where the Python/TypeScript ecosystem is stronger.
- **Decision:** Throttle and Clinical Trial Event Ledger are Go. Hybrid Retrieval Sidecar is Python. Strangler Migration is TypeScript or Python, chosen at project start.
- **Consequences:** Go 1.25+ required for projects 1–2. Do not fight the language for ergonomics; use the standard library and small dependencies.

## ADR-0003: Reproducible `make bench` is the only accepted source of numbers

- **Status:** Accepted (2026-12-05)
- **Context:** Portfolio benchmarks are frequently screenshots or hand-typed tables that cannot be reproduced.
- **Decision:** Every committed number must be produced by a committed harness and reproducible with `make bench` on a fresh clone against real Redis (or the real backing service). Literature figures are cited as targets to reproduce, never copied in as our results. Run-to-run variance is reported.
- **Consequences:** `bench/` holds shared conventions. `RESULTS.md` records hardware, command, run count, and variance. A failed reproduction is published honestly.

## ADR-0004: Real Redis via Docker, not mocks, for benchmarks and chaos tests

- **Status:** Accepted (2026-12-05)
- **Context:** The plan's central claim is that in-process mocks hide the hazards being measured (clock skew, partition behavior, Lua atomicity).
- **Decision:** `docker compose up -d` provides one limiter Redis and three Redlock nodes. Unit tests may use `miniredis` only for logic; integration/bench/chaos use real Redis.
- **Consequences:** Docker is required for the full suite. Tests that need real Redis are guarded by `THROTTLE_INTEGRATION=1`.

## ADR-0005: Fencing-token lease is the recommended lock; Redlock is a documented negative control

- **Status:** Accepted (2026-12-05)
- **Context:** Redlock's false-release behavior under partitions and clock skew is well documented. A correctness-critical lock needs a monotonic guard at the write site.
- **Decision:** Implement both. Ship the lease + monotonic fencing token as the safe path. Keep Redlock to demonstrate the failure mode. `LOCKING.md` states Redlock is unsuitable for correctness-critical sections without end-to-end fencing.
- **Consequences:** Lock consumers must pass the fencing token to the storage layer and enforce it in the write predicate.
