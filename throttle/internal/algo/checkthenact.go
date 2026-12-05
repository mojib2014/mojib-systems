package algo

import (
	"context"
	"runtime"
	"sync"
	"time"
)

type ctaState struct {
	start time.Time
	count int64
}

// CheckThenAct is a deliberately broken negative control. It reads the counter,
// releases the lock, then increments. Concurrent readers can all observe a
// value below the limit and over-admit. Never use this in production.
type CheckThenAct struct {
	mu     sync.Mutex
	limit  int64
	window time.Duration
	now    func() time.Time
	state  map[string]*ctaState
	// Pause runs between the read and the write. Tests set it to widen the race
	// deterministically; production callers should leave it nil.
	Pause func()
}

// NewCheckThenAct constructs the negative control.
func NewCheckThenAct(limit int64, window time.Duration, now func() time.Time) *CheckThenAct {
	if now == nil {
		now = time.Now
	}
	return &CheckThenAct{
		limit:  limit,
		window: window,
		now:    now,
		state:  make(map[string]*ctaState),
	}
}

// Allow implements the racy read-then-write pattern on purpose.
func (l *CheckThenAct) Allow(_ context.Context, key string) Decision {
	now := l.now()

	l.mu.Lock()
	st, ok := l.state[key]
	if !ok {
		st = &ctaState{start: now}
		l.state[key] = st
	}
	if now.Sub(st.start) >= l.window {
		st.start = now
		st.count = 0
	}
	observed := st.count
	l.mu.Unlock()

	if l.Pause != nil {
		l.Pause()
	} else {
		runtime.Gosched()
	}

	if observed >= l.limit {
		return Decision{Allowed: false, Remaining: 0, ResetAfter: l.window}
	}

	l.mu.Lock()
	st.count++
	remaining := l.limit - st.count
	l.mu.Unlock()

	return Decision{Allowed: true, Remaining: remaining, ResetAfter: l.window}
}

// Count exposes the raw counter so tests can prove over-admission.
func (l *CheckThenAct) Count(key string) int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	if st, ok := l.state[key]; ok {
		return st.count
	}
	return 0
}
