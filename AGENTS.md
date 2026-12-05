# Agent notes

## Commands

- `make -C throttle test` — format, vet, unit + integration tests (requires Docker Redis).
- `make -C throttle test-unit` — tests that need no Redis.
- `make -C throttle bench` — regenerate `throttle/RESULTS.md` (3 runs per point, median).
- `make -C throttle chaos` — 5s Redis outage + lock race.
- `make -C throttle chaos-long` — 30s outage variant.
- `make -C throttle run` — HTTP `:8080`, gRPC `:9090`.
- `make -C throttle proto` — regenerate gRPC code after editing `throttle/proto/throttle.proto`.

## Conventions

- Every committed number comes from `make bench` on real Redis. Never hand-edit `RESULTS.md`.
- Every project README follows `README-TEMPLATE.md`: problem → constraints → architecture → bench/eval method → numbers → trade-offs → what's next.
- No secrets committed. Use `.env.example`.
- Literature figures are reproduction targets, never copied in as results.
- Keep generated proto in sync with `make proto`.
