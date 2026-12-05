package algo

import (
	"context"
	"math"
	"sync"
	"time"
)

type slidingCounterState struct {
	start time.Time
	cur   int64
	prev  int64
}

// SlidingWindowCounter is the default general-purpose algorithm: O(1) memory,
// weighted two-bucket estimate, up to ~1.66x overshoot at a boundary.
type SlidingWindowCounter struct {
	mu     sync.Mutex
	limit  int64
	window time.Duration
	now    func() time.Time
	state  map[string]*slidingCounterState
}

// NewSlidingWindowCounter constructs a weighted sliding-window counter.
func NewSlidingWindowCounter(limit int64, window time.Duration, now func() time.Time) *SlidingWindowCounter {
	if now == nil {
		now = time.Now
	}
	return &SlidingWindowCounter{
		limit:  limit,
		window: window,
		now:    now,
		state:  make(map[string]*slidingCounterState),
	}
}

// Allow estimates the count in the trailing window and admits if under limit.
func (l *SlidingWindowCounter) Allow(_ context.Context, key string) Decision {
	now := l.now()
	l.mu.Lock()
	defer l.mu.Unlock()

	st, ok := l.state[key]
	if !ok {
		st = &slidingCounterState{start: now}
		l.state[key] = st
	}

	elapsed := now.Sub(st.start)
	if elapsed >= l.window {
		periods := int64(elapsed / l.window)
		if periods == 1 {
			st.prev = st.cur
		} else {
			st.prev = 0
		}
		st.cur = 0
		st.start = st.start.Add(time.Duration(periods) * l.window)
		elapsed = now.Sub(st.start)
	}

	weight := 1 - float64(elapsed)/float64(l.window)
	estimated := float64(st.prev)*weight + float64(st.cur)
	reset := st.start.Add(l.window).Sub(now)

	if estimated >= float64(l.limit) {
		return Decision{Allowed: false, Remaining: 0, ResetAfter: reset}
	}

	st.cur++
	remaining := int64(math.Floor(float64(l.limit) - estimated - 1))
	if remaining < 0 {
		remaining = 0
	}
	return Decision{Allowed: true, Remaining: remaining, ResetAfter: reset}
}
