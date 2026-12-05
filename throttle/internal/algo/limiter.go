package algo

import (
	"context"
	"time"
)

// Decision is the result of one admission attempt.
type Decision struct {
	Allowed    bool
	Remaining  int64
	ResetAfter time.Duration
}

// Limiter is the in-process algorithm contract. Implementations are used for
// boundary and concurrency tests; Redis-backed equivalents live in redisalgo.
type Limiter interface {
	Allow(ctx context.Context, key string) Decision
}

// Clock is injectable so boundary behavior can be tested without sleeping.
type Clock func() time.Time

// RealClock returns wall-clock time.
func RealClock() time.Time { return time.Now() }
