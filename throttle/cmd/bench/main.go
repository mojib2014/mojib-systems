// Command bench is the reproducible Throttle benchmark harness. It measures the
// Redis-backed algorithm matrix directly (not through the HTTP hop) so the
// numbers reflect the admission path and the Lua/round-trip cost.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mojibmohammad/mojib-systems/throttle/internal/lock"
	"github.com/mojibmohammad/mojib-systems/throttle/internal/redisalgo"
	"github.com/redis/go-redis/v9"
)

type environment struct {
	GoVersion string `json:"go_version"`
	GOOS      string `json:"goos"`
	GOARCH    string `json:"goarch"`
	NumCPU    int    `json:"num_cpu"`
	CPUModel  string `json:"cpu_model"`
	Hostname  string `json:"hostname"`
	GitSHA    string `json:"git_sha"`
	RedisAddr string `json:"redis_addr"`
	Timestamp string `json:"timestamp"`
}

type latencyResult struct {
	Algorithm   string  `json:"algorithm"`
	TargetRPS   int     `json:"target_rps"`
	AchievedRPS float64 `json:"achieved_rps"`
	P50MS       float64 `json:"p50_ms"`
	P95MS       float64 `json:"p95_ms"`
	P99MS       float64 `json:"p99_ms"`
	Allowed     int64   `json:"allowed"`
	Denied      int64   `json:"denied"`
	Errors      int64   `json:"errors"`
}

type overshootResult struct {
	Algorithm string  `json:"algorithm"`
	Limit     int64   `json:"limit"`
	Workers   int     `json:"workers"`
	Admitted  int64   `json:"admitted"`
	OverPct   float64 `json:"over_pct"`
}

type skewResult struct {
	Variant  string  `json:"variant"`
	Total    int     `json:"total"`
	Admitted int     `json:"admitted"`
	AdmitPct float64 `json:"admit_pct"`
}

type lockResult struct {
	Experiment string `json:"experiment"`
	Detail     string `json:"detail"`
	Expected   string `json:"expected"`
	Observed   bool   `json:"observed"`
}

type report struct {
	Environment environment       `json:"environment"`
	Runs        int               `json:"runs"`
	Latency     []latencyResult   `json:"latency"`
	Overshoot   []overshootResult `json:"overshoot"`
	Skew        []skewResult      `json:"skew"`
	Locks       []lockResult      `json:"locks"`
}

func main() {
	var (
		redisAddr  = flag.String("redis", envOr("THROTTLE_REDIS_ADDR", "127.0.0.1:6379"), "Redis address")
		algorithms = flag.String("algorithms", "fixed_window,token_bucket,sliding_window_counter,sliding_window_log", "comma-separated algorithms")
		rpsList    = flag.String("rps", "500,2000,5000,10000", "comma-separated target RPS")
		duration   = flag.Duration("duration", 2*time.Second, "measured duration per point")
		warmup     = flag.Duration("warmup", 500*time.Millisecond, "warmup duration per point")
		runs       = flag.Int("runs", 1, "measured runs per point (median reported)")
		workers    = flag.Int("concurrency", 64, "load-generator workers")
		limit      = flag.Int64("limit", 1_000_000, "per-key limit during the latency matrix")
		window     = flag.Duration("window", time.Second, "rate-limit window")
		outPath    = flag.String("out", "", "write markdown results to this path")
		jsonPath   = flag.String("json", "", "write raw JSON results to this path")
		smoke      = flag.Bool("smoke", false, "tiny run for CI")
		skipExtras = flag.Bool("skip-extras", false, "skip overshoot and skew experiments")
	)
	flag.Parse()

	if *smoke {
		*algorithms = "sliding_window_counter"
		*rpsList = "50"
		*duration = 300 * time.Millisecond
		*warmup = 100 * time.Millisecond
		*runs = 1
		*workers = 8
		*skipExtras = true
	}
	if *runs < 1 {
		*runs = 1
	}

	ctx := context.Background()
	rdb := redis.NewClient(&redis.Options{Addr: *redisAddr})
	defer rdb.Close()
	if err := rdb.Ping(ctx).Err(); err != nil {
		fmt.Fprintf(os.Stderr, "redis unavailable at %s: %v\n", *redisAddr, err)
		os.Exit(2)
	}
	limiter := redisalgo.New(rdb)

	algs, err := parseAlgorithms(*algorithms)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	rpsValues, err := parseInts(*rpsList)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}

	rep := report{Environment: captureEnvironment(*redisAddr), Runs: *runs}

	fmt.Fprintln(os.Stderr, "running latency matrix...")
	for _, alg := range algs {
		for _, rps := range rpsValues {
			pointRuns := make([]latencyResult, 0, *runs)
			for r := 0; r < *runs; r++ {
				pointRuns = append(pointRuns, runLoad(ctx, limiter, alg, rps, *workers, *warmup, *duration, *limit, *window))
			}
			res := medianLatency(alg, rps, pointRuns)
			rep.Latency = append(rep.Latency, res)
			fmt.Fprintf(os.Stderr, "  %-24s %5d rps -> achieved %8.1f rps, p50 %.3fms p95 %.3fms p99 %.3fms (%d run(s))\n",
				alg, rps, res.AchievedRPS, res.P50MS, res.P95MS, res.P99MS, *runs)
		}
	}

	if !*skipExtras {
		fmt.Fprintln(os.Stderr, "running concurrency overshoot (64 workers, limit 50)...")
		overshootAlgs := append([]redisalgo.Algorithm(nil), algs...)
		for _, extra := range []redisalgo.Algorithm{redisalgo.CheckThenAct, redisalgo.OptimisticWatchMulti} {
			if !containsAlgorithm(overshootAlgs, extra) {
				overshootAlgs = append(overshootAlgs, extra)
			}
		}
		for _, alg := range overshootAlgs {
			res := runOvershoot(ctx, limiter, alg, 50, 64)
			rep.Overshoot = append(rep.Overshoot, res)
			fmt.Fprintf(os.Stderr, "  %-24s admitted %d/%d (%+.1f%%)\n", alg, res.Admitted, res.Limit, res.OverPct)
		}

		fmt.Fprintln(os.Stderr, "running clock-skew experiment...")
		for _, variant := range []redisalgo.Algorithm{redisalgo.TokenBucket, redisalgo.TokenBucketCallerClock} {
			res := runSkew(ctx, limiter, variant, 1000, 100, time.Second)
			rep.Skew = append(rep.Skew, res)
			fmt.Fprintf(os.Stderr, "  %-32s admitted %d/%d (%.1f%%)\n", variant, res.Admitted, res.Total, res.AdmitPct)
		}

		fmt.Fprintln(os.Stderr, "running lock false-release experiments...")
		rep.Locks = runLocks(ctx, *redisAddr)
		for _, r := range rep.Locks {
			fmt.Fprintf(os.Stderr, "  %-24s expected=%q observed=%v (%s)\n", r.Experiment, r.Expected, r.Observed, r.Detail)
		}
	}

	if *jsonPath != "" {
		if err := writeJSON(*jsonPath, rep); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}

	md := renderMarkdown(rep)
	if *outPath != "" {
		if err := os.WriteFile(*outPath, []byte(md), 0o644); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		fmt.Fprintf(os.Stderr, "wrote %s\n", *outPath)
	} else {
		fmt.Print(md)
	}

	for _, r := range rep.Latency {
		if r.Errors > 0 || r.AchievedRPS == 0 {
			fmt.Fprintf(os.Stderr, "benchmark smoke failed: %s at %d rps had errors=%d achieved=%.1f\n", r.Algorithm, r.TargetRPS, r.Errors, r.AchievedRPS)
			os.Exit(1)
		}
	}
}

func parseAlgorithms(s string) ([]redisalgo.Algorithm, error) {
	parts := strings.Split(s, ",")
	out := make([]redisalgo.Algorithm, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		alg, err := redisalgo.ParseAlgorithm(p)
		if err != nil {
			return nil, err
		}
		out = append(out, alg)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no algorithms selected")
	}
	return out, nil
}

func parseInts(s string) ([]int, error) {
	parts := strings.Split(s, ",")
	out := make([]int, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		var n int
		if _, err := fmt.Sscan(p, &n); err != nil {
			return nil, fmt.Errorf("bad rps %q: %w", p, err)
		}
		if n <= 0 {
			return nil, fmt.Errorf("rps must be positive: %d", n)
		}
		out = append(out, n)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no rps values selected")
	}
	return out, nil
}

func runLoad(ctx context.Context, l *redisalgo.Limiter, alg redisalgo.Algorithm, targetRPS, workers int, warmup, duration time.Duration, limit int64, window time.Duration) latencyResult {
	keyPrefix := fmt.Sprintf("bench:%s:%d:%d", alg, targetRPS, time.Now().UnixNano())
	perWorker := float64(targetRPS) / float64(workers)
	interval := time.Duration(float64(time.Second) / perWorker)
	if interval < time.Microsecond {
		interval = time.Microsecond
	}

	var (
		measuring atomic.Bool
		mu        sync.Mutex
		latencies []time.Duration
		allowed   atomic.Int64
		denied    atomic.Int64
		errs      atomic.Int64
	)

	runCtx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			// Stagger worker phases so low target RPS does not turn into a
			// thundering herd of 64 simultaneous calls every interval.
			if offset := time.Duration(float64(interval) * float64(w) / float64(workers)); offset > 0 {
				select {
				case <-runCtx.Done():
					return
				case <-time.After(offset):
				}
			}
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			key := fmt.Sprintf("%s:%d", keyPrefix, w)
			for {
				select {
				case <-runCtx.Done():
					return
				case <-ticker.C:
					start := time.Now()
					d, err := l.Allow(ctx, alg, key, limit, window)
					lat := time.Since(start)
					if !measuring.Load() {
						continue
					}
					mu.Lock()
					latencies = append(latencies, lat)
					mu.Unlock()
					if err != nil {
						errs.Add(1)
					} else if d.Allowed {
						allowed.Add(1)
					} else {
						denied.Add(1)
					}
				}
			}
		}(w)
	}

	time.Sleep(warmup)
	measuring.Store(true)
	time.Sleep(duration)
	measuring.Store(false)
	cancel()
	wg.Wait()

	mu.Lock()
	sorted := append([]time.Duration(nil), latencies...)
	mu.Unlock()
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })

	total := allowed.Load() + denied.Load() + errs.Load()
	achieved := float64(total) / duration.Seconds()
	return latencyResult{
		Algorithm:   string(alg),
		TargetRPS:   targetRPS,
		AchievedRPS: achieved,
		P50MS:       ms(percentile(sorted, 0.50)),
		P95MS:       ms(percentile(sorted, 0.95)),
		P99MS:       ms(percentile(sorted, 0.99)),
		Allowed:     allowed.Load(),
		Denied:      denied.Load(),
		Errors:      errs.Load(),
	}
}

func containsAlgorithm(list []redisalgo.Algorithm, want redisalgo.Algorithm) bool {
	for _, a := range list {
		if a == want {
			return true
		}
	}
	return false
}

func medianLatency(alg redisalgo.Algorithm, rps int, runs []latencyResult) latencyResult {
	out := latencyResult{Algorithm: string(alg), TargetRPS: rps}
	if len(runs) == 0 {
		return out
	}
	p50 := make([]float64, len(runs))
	p95 := make([]float64, len(runs))
	p99 := make([]float64, len(runs))
	for i, r := range runs {
		p50[i] = r.P50MS
		p95[i] = r.P95MS
		p99[i] = r.P99MS
		out.AchievedRPS += r.AchievedRPS
		out.Allowed += r.Allowed
		out.Denied += r.Denied
		out.Errors += r.Errors
	}
	sort.Float64s(p50)
	sort.Float64s(p95)
	sort.Float64s(p99)
	out.AchievedRPS /= float64(len(runs))
	out.P50MS = medianFloat(p50)
	out.P95MS = medianFloat(p95)
	out.P99MS = medianFloat(p99)
	return out
}

func medianFloat(sorted []float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	mid := len(sorted) / 2
	if len(sorted)%2 == 1 {
		return sorted[mid]
	}
	return (sorted[mid-1] + sorted[mid]) / 2
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(p * float64(len(sorted)))
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000.0 }

func runOvershoot(ctx context.Context, l *redisalgo.Limiter, alg redisalgo.Algorithm, limit int64, workers int) overshootResult {
	key := fmt.Sprintf("bench:over:%s:%d", alg, time.Now().UnixNano())
	start := make(chan struct{})
	var admitted atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			d, err := l.Allow(ctx, alg, key, limit, 10*time.Second)
			if err == nil && d.Allowed {
				admitted.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()

	over := (float64(admitted.Load()) - float64(limit)) / float64(limit) * 100
	return overshootResult{
		Algorithm: string(alg),
		Limit:     limit,
		Workers:   workers,
		Admitted:  admitted.Load(),
		OverPct:   over,
	}
}

func runSkew(ctx context.Context, l *redisalgo.Limiter, alg redisalgo.Algorithm, total int, limit int64, window time.Duration) skewResult {
	key := fmt.Sprintf("bench:skew:%s:%d", alg, time.Now().UnixNano())
	// Caller clock is one full window behind the Redis clock for the whole run.
	caller := time.Now().Add(-window)
	admitted := 0
	for i := 0; i < total; i++ {
		d, err := l.Allow(ctx, alg, key, limit, window, redisalgo.WithCallerTime(caller))
		if err == nil && d.Allowed {
			admitted++
		}
	}
	return skewResult{
		Variant:  string(alg),
		Total:    total,
		Admitted: admitted,
		AdmitPct: float64(admitted) / float64(total) * 100,
	}
}

func runLocks(ctx context.Context, redisAddr string) []lockResult {
	out := make([]lockResult, 0, 2)

	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	defer rdb.Close()
	lease := lock.NewFencedLease(rdb)
	store := lock.NewGuardedStore(rdb)

	name := fmt.Sprintf("bench:lock:fence:%d", time.Now().UnixNano())
	token1, ok, err := lease.Acquire(ctx, name, 60*time.Millisecond)
	if err != nil || !ok {
		out = append(out, lockResult{
			Experiment: "fenced_lease",
			Detail:     fmt.Sprintf("acquire failed: ok=%v err=%v", ok, err),
			Expected:   "stale write rejected",
			Observed:   false,
		})
	} else {
		time.Sleep(100 * time.Millisecond)
		token2, ok2, err2 := lease.Acquire(ctx, name, 5*time.Second)
		if err2 != nil || !ok2 {
			out = append(out, lockResult{
				Experiment: "fenced_lease",
				Detail:     fmt.Sprintf("re-acquire failed: ok=%v err=%v", ok2, err2),
				Expected:   "stale write rejected",
				Observed:   false,
			})
		} else {
			_, _ = store.Write(ctx, name, token2, "fresh")
			staleAccepted, _ := store.Write(ctx, name, token1, "stale")
			out = append(out, lockResult{
				Experiment: "fenced_lease",
				Detail:     fmt.Sprintf("token1=%d token2=%d stale_write_accepted=%v", token1, token2, staleAccepted),
				Expected:   "stale write rejected",
				Observed:   !staleAccepted,
			})
		}
	}

	addrs := []string{"127.0.0.1:6381", "127.0.0.1:6382", "127.0.0.1:6383"}
	clients := make([]*redis.Client, 0, len(addrs))
	for _, addr := range addrs {
		clients = append(clients, redis.NewClient(&redis.Options{Addr: addr}))
	}
	defer func() {
		for _, c := range clients {
			_ = c.Close()
		}
	}()
	rl := lock.NewRedlock(clients)
	rname := fmt.Sprintf("bench:lock:redlock:%d", time.Now().UnixNano())
	if _, ok, err := rl.Acquire(ctx, rname, 60*time.Millisecond); err != nil || !ok {
		out = append(out, lockResult{
			Experiment: "redlock_naive_release",
			Detail:     fmt.Sprintf("acquire failed: ok=%v err=%v (are lock nodes 6381-6383 up?)", ok, err),
			Expected:   "new holder's lock deleted",
			Observed:   false,
		})
		return out
	}
	time.Sleep(100 * time.Millisecond)
	_, ok2, err := rl.Acquire(ctx, rname, 5*time.Second)
	if err != nil || !ok2 {
		out = append(out, lockResult{
			Experiment: "redlock_naive_release",
			Detail:     fmt.Sprintf("second acquire failed: ok=%v err=%v", ok2, err),
			Expected:   "new holder's lock deleted",
			Observed:   false,
		})
		return out
	}
	_ = rl.ReleaseNaive(ctx, rname)
	_, reok, _ := rl.Acquire(ctx, rname, 5*time.Second)
	out = append(out, lockResult{
		Experiment: "redlock_naive_release",
		Detail:     fmt.Sprintf("second_holder=%v lock_deleted_after_naive_release=%v", ok2, reok),
		Expected:   "new holder's lock deleted",
		Observed:   reok,
	})
	return out
}

func captureEnvironment(redisAddr string) environment {
	host, _ := os.Hostname()
	return environment{
		GoVersion: runtime.Version(),
		GOOS:      runtime.GOOS,
		GOARCH:    runtime.GOARCH,
		NumCPU:    runtime.NumCPU(),
		CPUModel:  cpuModel(),
		Hostname:  host,
		GitSHA:    gitSHA(),
		RedisAddr: redisAddr,
		Timestamp: time.Now().UTC().Format(time.RFC3339),
	}
}

func cpuModel() string {
	if runtime.GOOS == "darwin" {
		out, err := exec.Command("sysctl", "-n", "machdep.cpu.brand_string").Output()
		if err == nil {
			return strings.TrimSpace(string(out))
		}
	}
	data, err := os.ReadFile("/proc/cpuinfo")
	if err != nil {
		return "unknown"
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "model name") {
			if _, v, ok := strings.Cut(line, ":"); ok {
				return strings.TrimSpace(v)
			}
		}
	}
	return "unknown"
}

func gitSHA() string {
	out, err := exec.Command("git", "rev-parse", "--short", "HEAD").Output()
	if err != nil {
		return "uncommitted"
	}
	return strings.TrimSpace(string(out))
}

func writeJSON(path string, rep report) error {
	data, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o644)
}

func renderMarkdown(rep report) string {
	var b strings.Builder
	env := rep.Environment
	b.WriteString("# Throttle — Benchmark Results\n\n")
	b.WriteString("Generated by `make bench`. Do not edit by hand.\n\n")

	b.WriteString("## Environment\n\n")
	b.WriteString("| Field | Value |\n|---|---|\n")
	fmt.Fprintf(&b, "| Timestamp (UTC) | %s |\n", env.Timestamp)
	fmt.Fprintf(&b, "| Go | %s |\n", env.GoVersion)
	fmt.Fprintf(&b, "| OS / arch | %s / %s |\n", env.GOOS, env.GOARCH)
	fmt.Fprintf(&b, "| CPU | %s (%d logical) |\n", env.CPUModel, env.NumCPU)
	fmt.Fprintf(&b, "| Host | %s |\n", env.Hostname)
	fmt.Fprintf(&b, "| Git SHA | %s |\n", env.GitSHA)
	fmt.Fprintf(&b, "| Redis | %s (real, Docker) |\n", env.RedisAddr)

	b.WriteString("\n## Throughput / latency matrix\n\n")
	fmt.Fprintf(&b, "Method: real Redis, 64 load workers, 500ms warmup, 2s measured per point, %d run(s) per point with the median reported. ", rep.Runs)
	b.WriteString("Per-key limit is set high so the matrix measures admission cost rather than denial behavior. ")
	b.WriteString("Latency is measured around the full Lua/round-trip call.\n\n")
	b.WriteString("| Algorithm | Target RPS | Achieved RPS | p50 | p95 | p99 | Allowed (total) | Denied (total) | Errors (total) |\n")
	b.WriteString("|---|---:|---:|---:|---:|---:|---:|---:|---:|\n")
	for _, r := range rep.Latency {
		fmt.Fprintf(&b, "| %s | %d | %.1f | %.3f ms | %.3f ms | %.3f ms | %d | %d | %d |\n",
			r.Algorithm, r.TargetRPS, r.AchievedRPS, r.P50MS, r.P95MS, r.P99MS, r.Allowed, r.Denied, r.Errors)
	}

	if len(rep.Overshoot) > 0 {
		b.WriteString("\n## Concurrency overshoot\n\n")
		b.WriteString("Method: 64 workers released from a barrier, one admission attempt each, limit 50, 10s window. ")
		b.WriteString("`check_then_act` and `optimistic_watch_multi` are negative controls and are included even when they are not in the latency matrix; `sliding_window_log` is the exact reference.\n\n")
		b.WriteString("| Algorithm | Limit | Workers | Admitted | Over-admission |\n")
		b.WriteString("|---|---:|---:|---:|---:|\n")
		for _, r := range rep.Overshoot {
			fmt.Fprintf(&b, "| %s | %d | %d | %d | %+.1f%% |\n", r.Algorithm, r.Limit, r.Workers, r.Admitted, r.OverPct)
		}
	}

	if len(rep.Skew) > 0 {
		b.WriteString("\n## Clock skew\n\n")
		b.WriteString("Method: 1000 sequential requests, limit 100 per 1s window, caller timestamp fixed one window behind the Redis clock. ")
		b.WriteString("The Redis-clock token bucket ignores the caller; the caller-clock variant trusts it.\n\n")
		b.WriteString("| Variant | Total | Admitted | Admission rate |\n")
		b.WriteString("|---|---:|---:|---:|\n")
		for _, r := range rep.Skew {
			fmt.Fprintf(&b, "| %s | %d | %d | %.1f%% |\n", r.Variant, r.Total, r.Admitted, r.AdmitPct)
		}
	}

	if len(rep.Locks) > 0 {
		b.WriteString("\n## Lock false-release\n\n")
		b.WriteString("Method: acquire with a 60ms TTL, sleep 100ms, acquire again, then attempt a stale write (fencing lease) or an unconditional release (Redlock naive). ")
		b.WriteString("The fencing lease is the safe path; the Redlock naive release is the documented hazard.\n\n")
		b.WriteString("| Experiment | Expected | Observed | Detail |\n")
		b.WriteString("|---|---|---|---|\n")
		for _, r := range rep.Locks {
			fmt.Fprintf(&b, "| %s | %s | %v | %s |\n", r.Experiment, r.Expected, r.Observed, r.Detail)
		}
	}

	b.WriteString("\n## Notes\n\n")
	b.WriteString("- These are measurements from this machine and this run. Run-to-run variance is expected; re-run `make bench` to reproduce.\n")
	b.WriteString("- Literature figures in the plan are reproduction targets, not our results. The harness never copies them into this table.\n")
	b.WriteString("- The matrix calls the Redis limiter directly. The HTTP and gRPC hops add their own latency and are measured separately.\n")
	return b.String()
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
