// Command chaos runs failure-mode experiments against real Docker Redis:
// a Redis outage (fail-open preservation) and the lock false-release race.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"sort"
	"time"

	"github.com/mojibmohammad/mojib-systems/throttle/internal/lock"
	"github.com/mojibmohammad/mojib-systems/throttle/internal/server"
	"github.com/redis/go-redis/v9"
)

func main() {
	var (
		mode      = flag.String("mode", "all", "outage | lock-race | all")
		redisAddr = flag.String("redis", "127.0.0.1:6379", "limiter Redis address")
		container = flag.String("container", "mojib-systems-redis-limiter-1", "Docker container to pause")
		outage    = flag.Duration("outage", 5*time.Second, "outage duration (plan target: 30s)")
		baseline  = flag.Duration("baseline", 1*time.Second, "healthy baseline duration")
	)
	flag.Parse()

	ctx := context.Background()
	switch *mode {
	case "outage":
		runOutage(ctx, *redisAddr, *container, *baseline, *outage)
	case "lock-race":
		runLockRace(ctx)
	case "all":
		runOutage(ctx, *redisAddr, *container, *baseline, *outage)
		fmt.Println()
		runLockRace(ctx)
	default:
		fmt.Fprintf(os.Stderr, "unknown mode %q\n", *mode)
		os.Exit(2)
	}
}

type loadStats struct {
	total    int
	allowed  int
	denied   int
	degraded int
	errors   int
	p50      time.Duration
	p95      time.Duration
	p99      time.Duration
}

func measure(ctx context.Context, svc *server.Service, dur time.Duration) loadStats {
	deadline := time.Now().Add(dur)
	var latencies []time.Duration
	var st loadStats
	for time.Now().Before(deadline) {
		callCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		start := time.Now()
		out, err := svc.Check(callCtx, server.CheckInput{
			Key:       "chaos",
			Limit:     1_000_000,
			WindowMS:  1000,
			Algorithm: "sliding_window_counter",
		})
		latencies = append(latencies, time.Since(start))
		cancel()
		st.total++
		switch {
		case err != nil:
			st.errors++
		case out.Allowed:
			st.allowed++
			if out.Degraded {
				st.degraded++
			}
		default:
			st.denied++
		}
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	st.p50 = percentile(latencies, 0.50)
	st.p95 = percentile(latencies, 0.95)
	st.p99 = percentile(latencies, 0.99)
	return st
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

func successPct(st loadStats) float64 {
	if st.total == 0 {
		return 0
	}
	return float64(st.allowed) / float64(st.total) * 100
}

func runOutage(ctx context.Context, redisAddr, container string, baseline, outage time.Duration) {
	fmt.Println("## Redis outage (fail-open)")
	fmt.Printf("container=%s redis=%s baseline=%s outage=%s\n\n", container, redisAddr, baseline, outage)

	svc, err := server.NewService(server.Config{
		RedisAddr:        redisAddr,
		DefaultAlgorithm: "sliding_window_counter",
		FailMode:         "open",
		LeaseRedisAddr:   redisAddr,
		RedisTimeout:     100 * time.Millisecond,
		RedisMaxRetries:  -1,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "service: %v\n", err)
		os.Exit(1)
	}
	defer svc.Close()

	healthy := measure(ctx, svc, baseline)
	fmt.Printf("healthy baseline: total=%d success=%.1f%% degraded=%d p50=%s p95=%s p99=%s\n",
		healthy.total, successPct(healthy), healthy.degraded, healthy.p50, healthy.p95, healthy.p99)

	if err := docker(container, "pause"); err != nil {
		fmt.Fprintf(os.Stderr, "docker pause: %v\n", err)
		os.Exit(1)
	}
	defer func() { _ = exec.Command("docker", "unpause", container).Run() }()

	during := measure(ctx, svc, outage)
	fmt.Printf("during outage:    total=%d success=%.1f%% degraded=%d errors=%d p50=%s p95=%s p99=%s\n",
		during.total, successPct(during), during.degraded, during.errors, during.p50, during.p95, during.p99)

	if err := docker(container, "unpause"); err != nil {
		fmt.Fprintf(os.Stderr, "docker unpause: %v\n", err)
	}

	recovered := measure(ctx, svc, baseline)
	fmt.Printf("after recovery:   total=%d success=%.1f%% degraded=%d p50=%s p95=%s p99=%s\n",
		recovered.total, successPct(recovered), recovered.degraded, recovered.p50, recovered.p95, recovered.p99)

	fmt.Println("\nInterpretation: fail-open preserves availability at the cost of timeout latency during the outage. Fail-closed would preserve correctness and reject traffic; choose per scope and document it.")
}

func docker(container, action string) error {
	cmd := exec.Command("docker", action, container)
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

func runLockRace(ctx context.Context) {
	fmt.Println("## Lock false-release race")
	fmt.Println()

	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:6379"})
	defer rdb.Close()
	if err := rdb.Ping(ctx).Err(); err != nil {
		fmt.Fprintf(os.Stderr, "redis: %v\n", err)
		os.Exit(1)
	}

	lease := lock.NewFencedLease(rdb)
	store := lock.NewGuardedStore(rdb)
	name := fmt.Sprintf("chaos-fence-%d", time.Now().UnixNano())

	token1, ok, err := lease.Acquire(ctx, name, 60*time.Millisecond)
	if err != nil || !ok {
		fmt.Fprintf(os.Stderr, "fenced acquire: ok=%v err=%v\n", ok, err)
		os.Exit(1)
	}
	time.Sleep(100 * time.Millisecond)
	token2, ok, err := lease.Acquire(ctx, name, 5*time.Second)
	if err != nil || !ok {
		fmt.Fprintf(os.Stderr, "fenced re-acquire: ok=%v err=%v\n", ok, err)
		os.Exit(1)
	}
	_, _ = store.Write(ctx, name, token2, "fresh")
	staleAccepted, _ := store.Write(ctx, name, token1, "stale")

	fmt.Printf("fencing lease: token1=%d token2=%d stale_write_accepted=%v (want false)\n", token1, token2, staleAccepted)

	addrs := []string{"127.0.0.1:6381", "127.0.0.1:6382", "127.0.0.1:6383"}
	clients := make([]*redis.Client, 0, len(addrs))
	for _, addr := range addrs {
		c := redis.NewClient(&redis.Options{Addr: addr})
		defer c.Close()
		clients = append(clients, c)
	}
	rl := lock.NewRedlock(clients)
	rname := fmt.Sprintf("chaos-redlock-%d", time.Now().UnixNano())

	_, ok, err = rl.Acquire(ctx, rname, 60*time.Millisecond)
	if err != nil || !ok {
		fmt.Fprintf(os.Stderr, "redlock acquire: ok=%v err=%v\n", ok, err)
		os.Exit(1)
	}
	time.Sleep(100 * time.Millisecond)
	if _, ok, _ := rl.Acquire(ctx, rname, 5*time.Second); !ok {
		fmt.Fprintln(os.Stderr, "redlock second acquire failed unexpectedly")
		os.Exit(1)
	}
	_ = rl.ReleaseNaive(ctx, rname)
	reacquired, ok, _ := rl.Acquire(ctx, rname, 5*time.Second)
	fmt.Printf("redlock naive release: new holder lock deleted=%v (want true; this is the hazard)\n", ok)
	if ok {
		_ = rl.Release(ctx, rname, reacquired)
	}

	fmt.Println("\nInterpretation: Redlock cannot make a stalled holder harmless; a monotonic fencing token checked at the write site can. Use the lease+fencing path for correctness-critical sections.")
}
