package lock

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
)

var releaseScript = redis.NewScript(`
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
`)

var extendScript = redis.NewScript(`
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('PEXPIRE', KEYS[1], ARGV[2])
end
return 0
`)

// Redlock is the multi-node lock from the Redis docs. It is included to
// demonstrate the failure mode, not as the recommended production path.
type Redlock struct {
	clients     []*redis.Client
	quorum      int
	retryDelay  time.Duration
	nodeTimeout time.Duration
}

// NewRedlock constructs a Redlock over the supplied nodes.
func NewRedlock(clients []*redis.Client) *Redlock {
	quorum := len(clients)/2 + 1
	return &Redlock{
		clients:     clients,
		quorum:      quorum,
		retryDelay:  10 * time.Millisecond,
		nodeTimeout: 50 * time.Millisecond,
	}
}

// Quorum reports the number of nodes required for a successful acquire.
func (r *Redlock) Quorum() int { return r.quorum }

func randomValue() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return hex.EncodeToString([]byte(time.Now().String()))
	}
	return hex.EncodeToString(b)
}

// Acquire attempts to take the lock on a majority of nodes within the validity
// window (TTL minus elapsed time minus clock-drift allowance).
func (r *Redlock) Acquire(ctx context.Context, name string, ttl time.Duration) (string, bool, error) {
	value := randomValue()
	start := time.Now()
	successes := 0

	for _, client := range r.clients {
		nodeCtx, cancel := context.WithTimeout(ctx, r.nodeTimeout)
		ok, err := client.SetNX(nodeCtx, name, value, ttl).Result()
		cancel()
		if err == nil && ok {
			successes++
		}
	}

	elapsed := time.Since(start)
	drift := ttl/10 + 2*time.Millisecond
	validity := ttl - elapsed - drift
	if successes >= r.quorum && validity > 0 {
		return value, true, nil
	}

	_ = r.Release(ctx, name, value)
	return "", false, nil
}

// Release removes the lock only if this holder still owns it.
func (r *Redlock) Release(ctx context.Context, name, value string) error {
	var firstErr error
	for _, client := range r.clients {
		nodeCtx, cancel := context.WithTimeout(ctx, r.nodeTimeout)
		err := releaseScript.Run(nodeCtx, client, []string{name}, value).Err()
		cancel()
		if err != nil && !errors.Is(err, redis.Nil) && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// ReleaseNaive deletes the lock unconditionally. It exists only to reproduce
// the false-release hazard when a stalled holder wakes up after its TTL.
func (r *Redlock) ReleaseNaive(ctx context.Context, name string) error {
	var firstErr error
	for _, client := range r.clients {
		nodeCtx, cancel := context.WithTimeout(ctx, r.nodeTimeout)
		err := client.Del(nodeCtx, name).Err()
		cancel()
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// Extend refreshes the TTL if this holder still owns the lock on a quorum.
func (r *Redlock) Extend(ctx context.Context, name, value string, ttl time.Duration) (bool, error) {
	successes := 0
	for _, client := range r.clients {
		nodeCtx, cancel := context.WithTimeout(ctx, r.nodeTimeout)
		n, err := extendScript.Run(nodeCtx, client, []string{name}, value, ttl.Milliseconds()).Int64()
		cancel()
		if err == nil && n == 1 {
			successes++
		}
	}
	return successes >= r.quorum, nil
}
