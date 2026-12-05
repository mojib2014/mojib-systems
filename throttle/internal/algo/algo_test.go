package algo

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{t: time.Unix(1_700_000_000, 0)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

func TestTokenBucketBoundary(t *testing.T) {
	clk := newFakeClock()
	l := NewTokenBucket(10, time.Second, clk.Now)
	ctx := context.Background()

	for i := 0; i < 10; i++ {
		if d := l.Allow(ctx, "k"); !d.Allowed {
			t.Fatalf("request %d should be allowed", i)
		}
	}
	if d := l.Allow(ctx, "k"); d.Allowed {
		t.Fatal("11th request should be denied")
	}

	clk.Advance(100 * time.Millisecond)
	if d := l.Allow(ctx, "k"); !d.Allowed {
		t.Fatal("one token should have refilled after 100ms")
	}
	if d := l.Allow(ctx, "k"); d.Allowed {
		t.Fatal("only one token should have refilled")
	}
}

func TestFixedWindowBoundaryOvershoot(t *testing.T) {
	clk := newFakeClock()
	l := NewFixedWindow(10, time.Second, clk.Now)
	ctx := context.Background()

	for i := 0; i < 10; i++ {
		if d := l.Allow(ctx, "k"); !d.Allowed {
			t.Fatalf("request %d should be allowed in window 1", i)
		}
	}
	clk.Advance(time.Second)
	for i := 0; i < 10; i++ {
		if d := l.Allow(ctx, "k"); !d.Allowed {
			t.Fatalf("request %d should be allowed in window 2", i)
		}
	}
	// 20 admissions across a 1ms span straddling the boundary: the documented
	// 2x fixed-window overshoot.
	if d := l.Allow(ctx, "k"); d.Allowed {
		t.Fatal("21st request should be denied")
	}
}

func TestSlidingWindowLogBoundaryExact(t *testing.T) {
	clk := newFakeClock()
	l := NewSlidingWindowLog(5, time.Second, clk.Now)
	ctx := context.Background()

	for i := 0; i < 5; i++ {
		if d := l.Allow(ctx, "k"); !d.Allowed {
			t.Fatalf("request %d should be allowed", i)
		}
	}
	clk.Advance(999 * time.Millisecond)
	if d := l.Allow(ctx, "k"); d.Allowed {
		t.Fatal("must not admit before the oldest timestamp expires")
	}
	clk.Advance(time.Millisecond)
	if d := l.Allow(ctx, "k"); !d.Allowed {
		t.Fatal("must admit exactly when the oldest timestamp expires")
	}
}

func TestSlidingWindowLogExactUnderConcurrency(t *testing.T) {
	const (
		limit   = 50
		workers = 64
	)
	l := NewSlidingWindowLog(limit, time.Second, nil)
	ctx := context.Background()

	var admitted int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if l.Allow(ctx, "shared").Allowed {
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
	const (
		limit   = 50
		workers = 200
	)
	l := NewCheckThenAct(limit, time.Second, nil)
	l.Pause = func() { time.Sleep(2 * time.Millisecond) }
	ctx := context.Background()

	var admitted int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if l.Allow(ctx, "shared").Allowed {
				atomic.AddInt64(&admitted, 1)
			}
		}()
	}
	close(start)
	wg.Wait()

	if admitted <= limit {
		t.Fatalf("negative control did not over-admit: admitted %d, limit %d", admitted, limit)
	}
	if got := l.Count("shared"); got != admitted {
		t.Fatalf("counter %d != admitted %d", got, admitted)
	}
}

func TestSlidingWindowCounterApproximateBoundary(t *testing.T) {
	clk := newFakeClock()
	l := NewSlidingWindowCounter(10, time.Second, clk.Now)
	ctx := context.Background()

	for i := 0; i < 10; i++ {
		if d := l.Allow(ctx, "k"); !d.Allowed {
			t.Fatalf("request %d should be allowed", i)
		}
	}
	clk.Advance(time.Second)
	// Previous window is fully weighted at the start of the new window, so no
	// additional requests are admitted until it decays.
	if d := l.Allow(ctx, "k"); d.Allowed {
		t.Fatal("counter must respect the weighted previous window")
	}
	clk.Advance(500 * time.Millisecond)
	if d := l.Allow(ctx, "k"); !d.Allowed {
		t.Fatal("half-decayed previous window should admit")
	}
}
