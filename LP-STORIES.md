# Leadership Principle Story Log

Capture stories **while building**, not after. One entry per meaningful decision, incident, or measured surprise. Later, extract two STAR stories per project for Amazon and one ownership/impact narrative for Meta.

## Entry template

```
### <date> — <project> — <short title>
- LP(s): <Bias for Action | Dive Deep | Ownership | ...>
- Situation:
- Task:
- Action:
- Result (with number):
- What I would do differently:
```

## Entries

### 2026-12-05 — mojib-systems — Chose monorepo over four repos
- LP(s): Insist on Highest Standards, Frugality
- Situation: Four systems needed a shared benchmark convention and cross-links.
- Task: Pick a repo topology that would not rot before interviews.
- Action: One monorepo, per-project Makefiles, one credibility template.
- Result: Zero duplicated CI; cross-links are relative paths that cannot 404.
- What I would do differently: Nothing yet; revisit if release cadence diverges.

### 2026-12-05 — throttle — Chose Go for credible concurrency numbers
- LP(s): Dive Deep
- Situation: The portfolio must show sub-2ms p99 under contention, not a framework demo.
- Task: Choose a runtime where the measurement is about the algorithm, not the GC.
- Action: Go for Projects 1–2; standard library plus a small Redis client.
- Result: Sustained 10k RPS with p50 0.66ms, p95 1.08ms, p99 1.80ms on a 10-core M1 Pro with real Docker Redis.
- What I would do differently: Nothing; the harness, not the language, turned out to be the harder correctness problem.

### 2026-12-05 — throttle — Reproduced the over-admission negative control
- LP(s): Dive Deep, Insist on Highest Standards
- Situation: The plan claimed a check-then-act limiter over-admits by 29% at 64 workers.
- Task: Prove or disprove it on real Redis instead of citing it.
- Action: Implemented the racy pattern as a first-class negative control and ran 64 workers from a barrier with limit 50.
- Result: 64/50 admitted, +28.0% over-admission, within one admission of the target. Optimistic WATCH/MULTI refused 66% of capacity under the same barrier.
- What I would do differently: Add a barrier-synchronized in-memory variant too, so the negative control is reproducible without Redis.

### 2026-12-05 — throttle — Chose the default and the exact path explicitly
- LP(s): Ownership, Insist on Highest Standards
- Situation: One limiter cannot be both cheapest and exact.
- Task: Pick a default without hiding the exactness cost.
- Action: Sliding-window counter default (O(1), ~1.66x boundary error); sliding-window log for billing/quota scopes (O(n), exact).
- Result: Both sustain ~10k RPS here; the log is within ~0.02ms p99 of the counter at 10k. The decision is documented, not implied.
- What I would do differently: Add a per-scope cost budget so callers cannot silently choose the exact path for a hot key.

### 2026-12-05 — throttle — Made failover a measured choice
- LP(s): Bias for Action
- Situation: Redis will eventually be unreachable; the service needs a predictable answer.
- Task: Make fail-open vs fail-closed a documented, testable configuration.
- Action: `THROTTLE_FAIL_MODE` plus a chaos command that pauses the real Docker container and measures preserved request rate and latency.
- Result: Fail-open preserves availability at timeout latency; fail-closed preserves correctness. Both are runnable with `make chaos`.
- What I would do differently: Add a per-key fail mode so billing scopes can fail closed while public reads fail open.
