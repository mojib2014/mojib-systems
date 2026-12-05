package redisalgo

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/mojibmohammad/mojib-systems/throttle/internal/algo"
	"github.com/redis/go-redis/v9"
)

// Algorithm identifies a Redis-backed admission strategy.
type Algorithm string

const (
	FixedWindow            Algorithm = "fixed_window"
	TokenBucket            Algorithm = "token_bucket"
	SlidingWindowCounter   Algorithm = "sliding_window_counter"
	SlidingWindowLog       Algorithm = "sliding_window_log"
	CheckThenAct           Algorithm = "check_then_act"
	OptimisticWatchMulti   Algorithm = "optimistic_watch_multi"
	TokenBucketCallerClock Algorithm = "token_bucket_caller_clock"
)

// AllAlgorithms is the matrix documented in ALGORITHMS.md.
var AllAlgorithms = []Algorithm{
	FixedWindow,
	TokenBucket,
	SlidingWindowCounter,
	SlidingWindowLog,
	CheckThenAct,
	OptimisticWatchMulti,
	TokenBucketCallerClock,
}

// ParseAlgorithm maps a CLI/env string to an Algorithm.
func ParseAlgorithm(s string) (Algorithm, error) {
	for _, a := range AllAlgorithms {
		if string(a) == s {
			return a, nil
		}
	}
	return "", fmt.Errorf("unknown algorithm %q", s)
}

var (
	fixedScript         = redis.NewScript(luaFixedWindow)
	tokenScript         = redis.NewScript(luaTokenBucket)
	callerClockScript   = redis.NewScript(luaTokenBucketCallerClock)
	counterScript       = redis.NewScript(luaSlidingCounter)
	logScript           = redis.NewScript(luaSlidingLog)
	errOptimisticDenied = errors.New("optimistic transaction denied")
)

// Limiter executes the Redis-backed algorithm matrix against one Redis.
type Limiter struct {
	rdb    *redis.Client
	prefix string
}

// New constructs a limiter. prefix defaults to "throttle:".
func New(rdb *redis.Client) *Limiter {
	return &Limiter{rdb: rdb, prefix: "throttle:"}
}

// Options tunes a single admission call.
type Options struct {
	Cost       int64
	CallerTime time.Time
	MaxRetries int
}

// Option mutates Options.
type Option func(*Options)

// WithCost sets the token cost (default 1).
func WithCost(cost int64) Option { return func(o *Options) { o.Cost = cost } }

// WithCallerTime supplies a caller timestamp for the caller-clock negative
// control. Production algorithms ignore it.
func WithCallerTime(t time.Time) Option { return func(o *Options) { o.CallerTime = t } }

// WithMaxRetries sets the optimistic-lock retry budget (default 10).
func WithMaxRetries(n int) Option { return func(o *Options) { o.MaxRetries = n } }

// Allow makes one admission decision. window is the rolling window.
func (l *Limiter) Allow(ctx context.Context, algorithm Algorithm, key string, limit int64, window time.Duration, opts ...Option) (algo.Decision, error) {
	if limit <= 0 {
		return algo.Decision{Allowed: true}, nil
	}
	if window <= 0 {
		return algo.Decision{}, errors.New("window must be positive")
	}
	o := Options{Cost: 1, MaxRetries: 10}
	for _, fn := range opts {
		fn(&o)
	}
	if o.Cost <= 0 {
		o.Cost = 1
	}

	base := l.prefix + string(algorithm) + ":" + key
	windowMs := window.Milliseconds()

	switch algorithm {
	case FixedWindow:
		return l.runScript(ctx, fixedScript, []string{base}, limit, windowMs, o.Cost)
	case TokenBucket:
		return l.runScript(ctx, tokenScript, []string{base}, limit, windowMs, o.Cost)
	case SlidingWindowCounter:
		return l.runScript(ctx, counterScript, []string{base}, limit, windowMs, o.Cost)
	case SlidingWindowLog:
		return l.runScript(ctx, logScript, []string{base, base + ":seq"}, limit, windowMs, o.Cost)
	case TokenBucketCallerClock:
		caller := o.CallerTime
		if caller.IsZero() {
			caller = time.Now()
		}
		return l.runScript(ctx, callerClockScript, []string{base}, limit, windowMs, o.Cost, caller.UnixMilli())
	case CheckThenAct:
		return l.checkThenAct(ctx, base, limit, window)
	case OptimisticWatchMulti:
		return l.optimistic(ctx, base, limit, window, o.MaxRetries)
	default:
		return algo.Decision{}, fmt.Errorf("unsupported algorithm %q", algorithm)
	}
}

func (l *Limiter) runScript(ctx context.Context, script *redis.Script, keys []string, args ...int64) (algo.Decision, error) {
	values := make([]interface{}, len(args))
	for i, a := range args {
		values[i] = a
	}
	res, err := script.Run(ctx, l.rdb, keys, values...).Result()
	if err != nil {
		return algo.Decision{}, err
	}
	parts, ok := res.([]interface{})
	if !ok || len(parts) < 3 {
		return algo.Decision{}, fmt.Errorf("unexpected script result %T", res)
	}
	allowed := toInt64(parts[0]) == 1
	return algo.Decision{
		Allowed:    allowed,
		Remaining:  toInt64(parts[1]),
		ResetAfter: time.Duration(toInt64(parts[2])) * time.Millisecond,
	}, nil
}

func toInt64(v interface{}) int64 {
	switch n := v.(type) {
	case int64:
		return n
	case int:
		return int64(n)
	case string:
		var out int64
		fmt.Sscan(n, &out)
		return out
	case float64:
		return int64(n)
	default:
		return 0
	}
}

// checkThenAct is a non-atomic negative control: GET then INCR in separate
// round trips. Concurrent callers can over-admit.
func (l *Limiter) checkThenAct(ctx context.Context, base string, limit int64, window time.Duration) (algo.Decision, error) {
	now, err := l.rdb.Time(ctx).Result()
	if err != nil {
		return algo.Decision{}, err
	}
	windowMs := window.Milliseconds()
	bucket := now.UnixMilli() / windowMs
	k := fmt.Sprintf("%s:%d", base, bucket)

	n, err := l.rdb.Get(ctx, k).Int64()
	if err != nil && !errors.Is(err, redis.Nil) {
		return algo.Decision{}, err
	}
	reset := window - time.Duration(now.UnixMilli()%windowMs)*time.Millisecond
	if n >= limit {
		return algo.Decision{Allowed: false, Remaining: 0, ResetAfter: reset}, nil
	}
	if err := l.rdb.Incr(ctx, k).Err(); err != nil {
		return algo.Decision{}, err
	}
	if err := l.rdb.PExpire(ctx, k, 2*window).Err(); err != nil {
		return algo.Decision{}, err
	}
	remaining := limit - n - 1
	if remaining < 0 {
		remaining = 0
	}
	return algo.Decision{Allowed: true, Remaining: remaining, ResetAfter: reset}, nil
}

// optimistic is WATCH/MULTI: correct but refuses capacity under contention
// after the retry budget is exhausted. Another negative control.
func (l *Limiter) optimistic(ctx context.Context, base string, limit int64, window time.Duration, retries int) (algo.Decision, error) {
	if retries < 1 {
		retries = 1
	}
	now, err := l.rdb.Time(ctx).Result()
	if err != nil {
		return algo.Decision{}, err
	}
	windowMs := window.Milliseconds()
	bucket := now.UnixMilli() / windowMs
	k := fmt.Sprintf("%s:%d", base, bucket)
	reset := window - time.Duration(now.UnixMilli()%windowMs)*time.Millisecond

	for i := 0; i < retries; i++ {
		var observed int64
		err := l.rdb.Watch(ctx, func(tx *redis.Tx) error {
			n, err := tx.Get(ctx, k).Int64()
			if err != nil && !errors.Is(err, redis.Nil) {
				return err
			}
			if n >= limit {
				return errOptimisticDenied
			}
			observed = n
			_, err = tx.TxPipelined(ctx, func(p redis.Pipeliner) error {
				p.Incr(ctx, k)
				p.PExpire(ctx, k, 2*window)
				return nil
			})
			return err
		}, k)
		if errors.Is(err, errOptimisticDenied) {
			return algo.Decision{Allowed: false, Remaining: 0, ResetAfter: reset}, nil
		}
		if err == nil {
			remaining := limit - observed - 1
			if remaining < 0 {
				remaining = 0
			}
			return algo.Decision{Allowed: true, Remaining: remaining, ResetAfter: reset}, nil
		}
		if errors.Is(err, redis.TxFailedErr) {
			continue
		}
		return algo.Decision{}, err
	}
	// Retry budget exhausted: refuse capacity rather than risk over-admission.
	return algo.Decision{Allowed: false, Remaining: 0, ResetAfter: reset}, nil
}

// Ping verifies the backing Redis is reachable.
func (l *Limiter) Ping(ctx context.Context) error {
	return l.rdb.Ping(ctx).Err()
}
