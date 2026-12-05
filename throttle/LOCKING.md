# Distributed locking

Two implementations are provided, and they answer different questions.

## Redlock (3 nodes) — failure-mode demonstration

`internal/lock/redlock.go` implements the canonical multi-node Redlock:

1. Generate a random value.
2. `SET NX PX <ttl>` on every node with a short per-node timeout.
3. Acquire succeeds only if a majority of nodes accepted **and** `ttl - elapsed - drift > 0`.
4. Release only if the stored value matches (`GET`+`DEL` in a Lua script).

It is included to reproduce the known caveat, not as the recommended path. A holder whose process stalls past the TTL can wake up believing it still owns the lock while a second holder has already acquired it. `TestRedlockStalledHolderOverlaps` demonstrates the overlap. `TestRedlockNaiveReleaseDeletesNewHolder` demonstrates the false-release bug that appears when release is an unconditional `DEL`. The safe value-checked release avoids deleting the *new* holder's lock, but it does not stop the stalled holder from performing its critical-section work concurrently.

Kleppmann's critique remains valid: clock skew and TTL expiry create false confidence. A partition or a long GC pause is enough. The plan's literature figure (0.02% false releases under a 200ms partition vs 0% with a conditional-lease table) is a target to reproduce, not a claim we copy.

## Lease + monotonic fencing token — recommended

`internal/lock/fenced.go` implements the safe pattern:

- **Acquire** atomically checks that the lease key is free, then `INCR`s a separate fencing counter and writes the token into the lease key with a short TTL. The counter is bumped **only on a successful claim**.
- **Reaper behavior:** there is no reaper that bumps the token on expiry. Expiry only frees the lease. The next successful claim bumps the token.
- **Release / Renew** compare the stored token, so a stale holder cannot free or extend the new holder's lease.
- **Write guard:** `GuardedStore.Write` accepts a write only if its token is at least the highest token the store has seen (`WHERE FencingToken >= @token`). A stalled worker fails this guard even if it still thinks it holds the lease.

The test `TestFencedLeaseRejectsStaleHolder` shows the sequence: token 1 expires, token 2 is claimed, token 2 writes successfully, and token 1's late write is rejected.

## Decision

> Redlock is unsuitable for correctness-critical sections without fencing tokens wired end-to-end. Use short TTLs, pass fencing tokens downstream, and monitor WAIT latency. The recommended path is the lease + monotonic fencing token, with the token enforced at the storage write.

Operational rules:

1. Keep lease TTLs short (seconds, not minutes) and renew only while work is actively progressing.
2. Pass the fencing token to every downstream write. A token that stops at the lock boundary buys nothing.
3. Monitor `WAIT` latency and lease-renew failures. A rising renew-failure rate is an early signal of stalls or partitions.
4. Never use an unconditional `DEL` to release a lock.
5. Treat Redlock as a teaching/diagnostic tool, not a correctness guarantee.

## What the chaos test proves

`make chaos` pauses the limiter Redis and runs the lock race. Measured output from the committed run:

```
fencing lease: token1=1 token2=2 stale_write_accepted=false (want false)
redlock naive release: new holder lock deleted=true (want true; this is the hazard)
```

- The fencing lease rejects the stale write after the lease expired and a new holder claimed a higher token.
- The Redlock naive release deletes the new holder's lock, which is exactly the hazard fencing tokens eliminate.
