package algo

import (
	"context"
	"sync"
	"time"
)

// SlidingWindowLog is the exact algorithm: O(n) memory per key, but it never
// over-admits at a window boundary. Used for exactness-critical scopes.
type SlidingWindowLog struct {
	mu     sync.Mutex
	limit  int64
	window time.Duration
	now    func() time.Time
	state  map[string][]time.Time
}

// NewSlidingWindowLog constructs an exact sliding-window log.
func NewSlidingWindowLog(limit int64, window time.Duration, now func() time.Time) *SlidingWindowLog {
	if now == nil {
		now = time.Now
	}
	return &SlidingWindowLog{
		limit:  limit,
		window: window,
		now:    now,
		state:  make(map[string][]time.Time),
	}
}

// Allow trims expired timestamps, then admits only if the exact count is below
// the limit.
func (l *SlidingWindowLog) Allow(_ context.Context, key string) Decision {
	now := l.now()
	cutoff := now.Add(-l.window)

	l.mu.Lock()
	defer l.mu.Unlock()

	log := l.state[key]
	i := 0
	for i < len(log) && !log[i].After(cutoff) {
		i++
	}
	if i > 0 {
		log = log[i:]
	}

	if int64(len(log)) >= l.limit {
		reset := l.window
		if len(log) > 0 {
			reset = log[0].Add(l.window).Sub(now)
		}
		l.state[key] = log
		return Decision{Allowed: false, Remaining: 0, ResetAfter: reset}
	}

	log = append(log, now)
	l.state[key] = log
	return Decision{
		Allowed:    true,
		Remaining:  l.limit - int64(len(log)),
		ResetAfter: l.window,
	}
}
