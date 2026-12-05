# Benchmark convention

All benchmarks in this repo follow the same rules so numbers are comparable across projects.

1. **Reproducible command.** A fresh clone runs `make bench` with no cached artifacts. The harness is committed; no screenshots.
2. **Real dependencies.** Real Redis (Docker), real database, real model API or a pinned local model. In-process mocks are for unit tests only.
3. **Record the environment.** CPU model, core count, RAM, OS, Go/Node/Python version, commit SHA, and container limits go in `RESULTS.md`.
4. **Warmup before measurement.** Discard warmup iterations; report the number of measured runs.
5. **Report the tail.** p50/p95/p99 are mandatory. If p99 is embarrassing, publish it. Include run-to-run variance.
6. **Include a negative control.** A deliberately bad strategy that the harness can also run, so the good numbers are anchored.
7. **Never copy literature numbers as results.** Literature values are cited as targets. Our own measurement is what goes in the table.
8. **Commit the raw output.** Machine-readable JSON/CSV goes under `bench/results/` (gitignored) and the summarized table plus command goes into `RESULTS.md` (committed).

## Hardware recorded by the harness

The Go harness prints a `# environment` block containing `runtime.Version()`, `GOOS/GOARCH`, `NumCPU`, and the git SHA. `RESULTS.md` must include it verbatim.
