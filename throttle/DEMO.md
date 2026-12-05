# 3-minute terminal demo script

Record at 1440×900 or larger, terminal font ≥ 16pt. Keep the prompt visible. The goal is to show correctness evidence and failure behavior, not a UI tour.

## 0:00–0:20 — Frame the problem

```sh
cd ~/Desktop/mojib-systems
sed -n '1,12p' throttle/README.md
```

Say: "Per-instance limiters multiply the limit by the number of instances. Throttle makes one atomic decision in Redis, never trusts caller time, and documents what happens when Redis dies."

## 0:20–0:55 — Prove exactness and the negative control

```sh
docker compose up -d
make -C throttle test-unit
```

Then show the two tests that matter:

```sh
go test ./throttle/internal/algo/ -run 'ExactUnderConcurrency|CheckThenActOverAdmits' -v
```

Say: "The sliding-window log admits exactly 50 of 64 workers. The check-then-act negative control over-admits, which is the hazard we are measuring."

## 0:55–1:35 — Live service and fencing lock

```sh
make -C throttle run
```

In a second pane:

```sh
curl -s localhost:8080/v1/check -H 'content-type: application/json' \
  -d '{"key":"user:42","limit":2,"window_ms":10000}'

TOKEN=$(curl -s localhost:8080/v1/lock/acquire -H 'content-type: application/json' \
  -d '{"name":"job:7","ttl_ms":5000,"kind":"lease"}' | python3 -c 'import sys,json;print(json.load(sys.stdin)["token"])')

curl -s localhost:8080/v1/lock/write -H 'content-type: application/json' \
  -d "{\"name\":\"job:7\",\"token\":$TOKEN,\"state\":\"running\"}"

curl -s localhost:8080/v1/lock/write -H 'content-type: application/json' \
  -d '{"name":"job:7","token":1,"state":"stale"}'
```

Say: "The fresh token is accepted. The stale token is rejected at the write site, which is what makes a stalled holder harmless."

## 1:35–2:15 — Numbers

```sh
sed -n '17,60p' throttle/RESULTS.md
```

Say: "10,000 RPS sustained, p50 0.66ms, p95 1.08ms, p99 1.80ms on real Docker Redis. The exact log is within about 0.02ms p99. The negative controls reproduced +28% over-admission and 66% capacity refusal."

## 2:15–2:50 — Failure modes

```sh
make -C throttle chaos
```

Say: "During a 5-second Redis pause, fail-open served 100% of requests with a bounded 102ms timeout. The fencing lease rejected the stale write; the Redlock naive release deleted the new holder's lock. That is why the lease plus fencing token is the recommended path."

## 2:50–3:00 — Close

Say: "The trade-off is explicit: sliding-window counter by default, exact log for billing and quota, fail-open for public reads, fail-closed for correctness-critical scopes. Reproduce everything with `make bench` and `make chaos`."

## Recording checklist

- [ ] 1440×900 or larger, font ≥ 16pt
- [ ] `docker compose up -d` is already healthy before recording
- [ ] Run `make -C throttle bench` once before recording so `RESULTS.md` is current
- [ ] No secrets or unrelated windows on screen
- [ ] Upload and link the video in the README production gate
