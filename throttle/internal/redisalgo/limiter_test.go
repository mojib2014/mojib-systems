package redisalgo

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func newTestLimiter(t *testing.T) *Limiter {
	t.Helper()
	if os.Getenv("THROTTLE_INTEGRATION") != "1" {
		t.Skip("set THROTTLE_INTEGRATION=1 to run Redis integration tests")
	}
	addr := os.Getenv("THROTTLE_REDIS_ADDR")
	if addr == "" {
		addr = "127.0.0.1:6379"
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Fatalf("redis unavailable at %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = rdb.Close() })
	return New(rdb)
}

func uniqueKey(t *testing.T) string {
	return fmt.Sprintf("test:%s:%d", t.Name(), time.Now().UnixNano())
}

func TestScriptAlgorithmsAllowThenDeny(t *testing.T) {
	l := newTestLimiter(t)
	ctx := context.Background()

	for _, alg := range []Algorithm{FixedWindow, TokenBucket, SlidingWindowCounter, SlidingWindowLog} {
		t.Run(string(alg), func(t *testing.T) {
			key := uniqueKey(t)
			for i := 0; i < 5; i++ {
				d, err := l.Allow(ctx, alg, key, 5, 10*time.Second)
				if err != nil {
					t.Fatalf("allow %d: %v", i, err)
				}
				if !d.Allowed {
					t.Fatalf("request %d should be allowed", i)
				}
			}
			d, err := l.Allow(ctx, alg, key, 5, 10*time.Second)
			if err != nil {
				t.Fatalf("6th allow: %v", err)
			}
			if d.Allowed {
				t.Fatal("6th request should be denied")
			}
		})
	}
}

func TestSlidingLogExactUnderConcurrency(t *testing.T) {
	l := newTestLimiter(t)
	ctx := context.Background()
	key := uniqueKey(t)

	const (
		limit   = 50
		workers = 64
	)
	var admitted int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			d, err := l.Allow(ctx, SlidingWindowLog, key, limit, time.Minute)
			if err != nil {
				t.Errorf("allow: %v", err)
				return
			}
			if d.Allowed {
				atomic.AddInt64(&admitted, 1)
			}
		}()
	}
	close(start)
	wg.Wait()

	if admitted != limit {
		t.Fatalf("exactness violated: admitted %d, want %d", admitted, limit)
	}
}

func TestCheckThenActOverAdmits(t *testing.T) {
	l := newTestLimiter(t)
	ctx := context.Background()
	key := uniqueKey(t)

	const (
		limit   = 20
		workers = 200
	)
	var admitted int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			d, err := l.Allow(ctx, CheckThenAct, key, limit, 10*time.Second)
			if err != nil {
				t.Errorf("allow: %v", err)
				return
			}
			if d.Allowed {
				atomic.AddInt64(&admitted, 1)
			}
		}()
	}
	close(start)
	wg.Wait()

	if admitted <= limit {
		t.Fatalf("negative control did not over-admit: admitted %d, limit %d", admitted, limit)
	}
}

func TestTokenBucketUsesRedisClock(t *testing.T) {
	l := newTestLimiter(t)
	ctx := context.Background()
	key := uniqueKey(t)

	// A caller clock one second behind must not change the decision: the script
	// ignores it entirely.
	skewed := time.Now().Add(-time.Second)
	for i := 0; i < 5; i++ {
		d, err := l.Allow(ctx, TokenBucket, key, 5, time.Minute, WithCallerTime(skewed))
		if err != nil {
			t.Fatalf("allow %d: %v", i, err)
		}
		if !d.Allowed {
			t.Fatalf("request %d should be allowed", i)
		}
	}
	d, err := l.Allow(ctx, TokenBucket, key, 5, time.Minute, WithCallerTime(skewed))
	if err != nil {
		t.Fatalf("6th allow: %v", err)
	}
	if d.Allowed {
		t.Fatal("caller timestamp must not influence the Redis-clock token bucket")
	}
}

func TestCallerClockVariantIsSkewSensitive(t *testing.T) {
	l := newTestLimiter(t)
	ctx := context.Background()
	key := uniqueKey(t)

	base := time.Now()
	admitted := 0
	for i := 0; i < 20; i++ {
		// Every request claims a full window has elapsed. The caller-clock
		// variant trusts it and refills; this is the documented hazard.
		caller := base.Add(time.Duration(i) * time.Minute)
		d, err := l.Allow(ctx, TokenBucketCallerClock, key, 5, time.Minute, WithCallerTime(caller))
		if err != nil {
			t.Fatalf("allow %d: %v", i, err)
		}
		if d.Allowed {
			admitted++
		}
	}
	if admitted != 20 {
		t.Fatalf("expected caller-clock variant to over-admit all 20, admitted %d", admitted)
	}
}
