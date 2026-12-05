package algo

import (
	"context"
	"sync"
	"time"
)

type tokenBucketState struct {
	tokens float64
	last   time.Time
}

// TokenBucket is the in-memory token-bucket reference implementation.
// Capacity == limit and the bucket refills at limit/window.
type TokenBucket struct {
	mu       sync.Mutex
	limit    float64
	window   time.Duration
	now      func() time.Time
	state    map[string]*tokenBucketState
	allowAll bool
}

// NewTokenBucket constructs an in-memory token bucket.
func NewTokenBucket(limit int64, window time.Duration, now func() time.Time) *TokenBucket {
	if now == nil {
		now = time.Now
	}
	return &TokenBucket{
		limit:  float64(limit),
		window: window,
		now:    now,
		state:  make(map[string]*tokenBucketState),
	}
}

// Allow consumes one token if available.
func (l *TokenBucket) Allow(_ context.Context, key string) Decision {
	now := l.now()
	l.mu.Lock()
	defer l.mu.Unlock()

	st, ok := l.state[key]
	if !ok {
		st = &tokenBucketState{tokens: l.limit, last: now}
		l.state[key] = st
	}

	ratePerSec := l.limit / l.window.Seconds()
	elapsed := now.Sub(st.last)
	if elapsed > 0 {
		st.tokens += elapsed.Seconds() * ratePerSec
		if st.tokens > l.limit {
			st.tokens = l.limit
		}
		st.last = now
	}

	const epsilon = 1e-9
	if st.tokens+epsilon < 1 {
		var wait time.Duration
		if ratePerSec > 0 {
			wait = time.Duration((1 - st.tokens) / ratePerSec * float64(time.Second))
		}
		return Decision{Allowed: false, Remaining: 0, ResetAfter: wait}
	}

	st.tokens--
	if st.tokens < 0 {
		st.tokens = 0
	}
	return Decision{Allowed: true, Remaining: int64(st.tokens), ResetAfter: l.window}
}
