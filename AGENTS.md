# Agent notes

## Commands

### Throttle

- `make -C throttle test` — format, vet, unit + integration tests (requires Docker Redis).
- `make -C throttle test-unit` — tests that need no Redis.
- `make -C throttle bench` — regenerate `throttle/RESULTS.md` (3 runs per point, median).
- `make -C throttle chaos` — 5s Redis outage + lock race.
- `make -C throttle chaos-long` — 30s outage variant.
- `make -C throttle run` — HTTP `:8080`, gRPC `:9090`.
- `make -C throttle proto` — regenerate gRPC code after editing `throttle/proto/throttle.proto`.

### Clinical Trial Event Ledger

- `make -C clinical-ledger up` — Kafka, Schema Registry, Postgres (root `docker-compose.yml`).
- `make -C clinical-ledger init` — register Avro schemas, create topics, migrate Postgres.
- `make -C clinical-ledger serve` — projector + HTTP `:8090`.
- `make -C clinical-ledger produce` — 500 synthetic adverse-event reports.
- `make -C clinical-ledger inject` — duplicate, malformed, schema-mismatch failure injections.
- `make -C clinical-ledger rebuild` — blue-green rebuild into the inactive projection and swap.
- `make -C clinical-ledger bench` — 60s, 10k reports/min; writes `RESULTS.md` + `results.json`.
- `make -C clinical-ledger test` — unit tests, no Docker.
- `make -C clinical-ledger test-integration` — Postgres/Kafka tests with `-race`; uses `trial_test`.
- `make -C clinical-ledger reset` — truncate the local demo projections.

## Conventions

- Every committed number comes from the project-local `make bench` on real infrastructure. Never hand-edit `RESULTS.md`.
- Every project README follows `README-TEMPLATE.md`: problem → constraints → architecture → bench/eval method → numbers → trade-offs → what's next.
- No secrets committed. Use `.env.example`.
- Literature figures are reproduction targets, never copied in as results.
- Keep generated proto in sync with `make -C throttle proto`.
- The Go module path is `github.com/mojib2014/mojib-systems`.
- Do not commit unless the user explicitly asks. Stage intended files and provide a concise commit message.
- The ledger uses synthetic data only. Never claim HIPAA compliance; say "HIPAA-aligned design patterns".
- The ledger's `make bench` uses `trial_bench` and a unique Kafka topic; it does not modify the demo `trial` tables or projections.
- Integration tests require Docker and `LEDGER_INTEGRATION=1`; the Makefile target sets it and uses `trial_test`.
