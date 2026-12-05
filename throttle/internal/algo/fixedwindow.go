package algo

import (
	"context"
	"sync"
	"time"
)

type fixedWindowState struct {
	start time.Time
	count int64
}

// FixedWindow is the cheap, approximate baseline. It allows up to 2x the
// configured limit across a window boundary.
type FixedWindow struct {
	mu     sync.Mutex
	limit  int64
	window time.Duration
	now    func() time.Time
	state  map[string]*fixedWindowState
}

// NewFixedWindow constructs a fixed-window limiter.
func NewFixedWindow(limit int64, window time.Duration, now func() time.Time) *FixedWindow {
	if now == nil {
		now = time.Now
	}
	return &FixedWindow{
		limit:  limit,
		window: window,
		now:    now,
		state:  make(map[string]*fixedWindowState),
	}
}

// Allow increments the current window if the key is under the limit.
func (l *FixedWindow) Allow(_ context.Context, key string) Decision {
	now := l.now()
	l.mu.Lock()
	defer l.mu.Unlock()

	st, ok := l.state[key]
	if !ok {
		st = &fixedWindowState{start: now}
		l.state[key] = st
	}

	if now.Sub(st.start) >= l.window {
		st.start = now
		st.count = 0
	}

	if st.count >= l.limit {
		return Decision{
			Allowed:    false,
			Remaining:  0,
			ResetAfter: st.start.Add(l.window).Sub(now),
		}
	}

	st.count++
	return Decision{
		Allowed:    true,
		Remaining:  l.limit - st.count,
		ResetAfter: st.start.Add(l.window).Sub(now),
	}
}
