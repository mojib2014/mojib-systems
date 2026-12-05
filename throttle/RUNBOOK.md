# Runbook — Throttle

## Service shape

- HTTP: `:8080` (`/v1/check`, `/v1/lock/*`, `/healthz`, `/metrics`)
- gRPC: `:9090` (`throttle.v1.Throttle`)
- Limiter Redis: `THROTTLE_REDIS_ADDR` (default `127.0.0.1:6379`)
- Redlock nodes: `THROTTLE_REDLOCK_ADDRS` (default `6381,6382,6383`)
- Lease Redis: `THROTTLE_LEASE_REDIS_ADDR` (defaults to the limiter Redis)

## Alerts

| Alert | Condition | Action |
|---|---|---|
| `ThrottleRedisDown` | `/healthz` non-200 for 30s | Check Redis container/network; confirm fail mode; page if fail-closed scope is affected |
| `ThrottleErrorRate` | `rate(throttle_errors_total[5m]) > 1%` | Inspect Redis latency and Lua errors; check recent deploy |
| `ThrottleFailOpenSpike` | `rate(throttle_fail_open_total[5m]) > 0` | Confirm the degraded scope is acceptable; if not, switch to fail-closed |
| `ThrottleLocksHeldLeak` | `throttle_locks_held` grows without bound | Look for missing releases / renew failures; inspect lease TTLs |
| `ThrottleP99` | p99 > 10ms for 5m | Check Redis CPU, network RTT, sorted-set growth on exact scopes |

## Redis outage

1. Determine the configured fail mode (`THROTTLE_FAIL_MODE`).
   - `open`: requests continue; decisions are marked `degraded=true`. Availability preserved, correctness relaxed.
   - `closed`: requests are denied; correctness preserved, availability lost.
2. Check the container: `docker ps`, `docker logs mojib-systems-redis-limiter-1`.
3. Restart if needed: `docker compose up -d redis-limiter`.
4. Confirm recovery: `curl -s localhost:8080/healthz` and watch `throttle_fail_open_total` stop increasing.
5. Record the outage window and preserved-request rate in the incident log. Re-run `make chaos` to reproduce the shape.

Measured shape (5s pause, fail-open, 100ms Redis timeout): 49/49 requests served, all `degraded=true`, p50 102ms, p99 115ms. Fail-open preserves availability but adds timeout latency; set `THROTTLE_REDIS_TIMEOUT_MS` to the largest latency you are willing to pay during an outage. `THROTTLE_REDIS_MAX_RETRIES=-1` disables retries so a hung connection fails fast. Use fail-closed for billing/quota scopes where denying traffic is safer than admitting without a limit decision.

## Lock stuck / WAIT latency rising

1. Inspect the lease: `redis-cli -p 6379 GET throttle:lease:<name>` and `TTL ...`.
2. Inspect the fence counter: `redis-cli -p 6379 GET throttle:fence:<name>`.
3. Do **not** bump the fence counter manually. The next successful claim does it.
4. If a holder is truly gone, wait for TTL expiry or delete the lease key only after confirming the holder cannot resume.
5. Check `throttle_locks_held` and renew-failure logs.

## Rollback

1. `git revert <sha>` (or redeploy the previous image).
2. Restart the service.
3. Verify `/healthz`, `/metrics`, and a known `/v1/check` decision.
4. Re-run the smoke benchmark: `make -C throttle smoke`.

## Rebuild / restart

```sh
docker compose up -d
make -C throttle test
make -C throttle smoke
make -C throttle bench     # regenerates RESULTS.md
make -C throttle chaos     # 5s outage + lock race
make -C throttle chaos-long # 30s outage, matching the plan's target run
```

## Benchmark reproduction

A fresh clone must produce `RESULTS.md` with:

```sh
docker compose up -d
make -C throttle bench
```

If numbers differ materially, check CPU model, Docker resource limits, Redis version, and run-to-run variance. Never edit `RESULTS.md` by hand.

## Known gaps

- No authentication on the HTTP/gRPC surfaces yet.
- No Prometheus scrape config or dashboards committed; `/metrics` is the integration point.
- The in-memory keyed limiters do not evict idle keys; the Redis implementations expire keys with TTLs.
- Redlock is a demonstration path and is disabled unless `THROTTLE_REDLOCK_ADDRS` is set.
