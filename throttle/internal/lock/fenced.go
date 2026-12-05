package lock

import (
	"context"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// acquireLeaseScript claims the lease only if it is free, and bumps the fencing
// counter only on a successful claim. The reaper never bumps the token.
var acquireLeaseScript = redis.NewScript(`
if redis.call('EXISTS', KEYS[1]) == 1 then
  return 0
end
local token = redis.call('INCR', KEYS[2])
redis.call('SET', KEYS[1], token, 'PX', ARGV[1])
return token
`)

var releaseLeaseScript = redis.NewScript(`
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
`)

var renewLeaseScript = redis.NewScript(`
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('PEXPIRE', KEYS[1], ARGV[2])
end
return 0
`)

var fencedWriteScript = redis.NewScript(`
local current = tonumber(redis.call('HGET', KEYS[1], 'fencing') or '0')
if tonumber(ARGV[1]) >= current then
  redis.call('HSET', KEYS[1], 'fencing', ARGV[1], 'state', ARGV[2])
  return 1
end
return 0
`)

// FencedLease is the recommended lock: a short TTL plus a monotonically
// increasing fencing token that the storage layer enforces on every write.
type FencedLease struct {
	rdb *redis.Client
}

// NewFencedLease constructs a lease backed by one Redis.
func NewFencedLease(rdb *redis.Client) *FencedLease {
	return &FencedLease{rdb: rdb}
}

// Acquire returns a fencing token. A zero token with ok=false means the lease
// is held by someone else.
func (l *FencedLease) Acquire(ctx context.Context, name string, ttl time.Duration) (int64, bool, error) {
	token, err := acquireLeaseScript.Run(ctx, l.rdb,
		[]string{leaseKey(name), fenceKey(name)}, ttl.Milliseconds()).Int64()
	if err != nil {
		return 0, false, err
	}
	if token == 0 {
		return 0, false, nil
	}
	return token, true, nil
}

// Release frees the lease only if the token still owns it.
func (l *FencedLease) Release(ctx context.Context, name string, token int64) (bool, error) {
	n, err := releaseLeaseScript.Run(ctx, l.rdb, []string{leaseKey(name)}, token).Int64()
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

// Renew extends the lease if the token still owns it.
func (l *FencedLease) Renew(ctx context.Context, name string, token int64, ttl time.Duration) (bool, error) {
	n, err := renewLeaseScript.Run(ctx, l.rdb, []string{leaseKey(name)}, token, ttl.Milliseconds()).Int64()
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

// GuardedStore is the write target. It rejects any write whose fencing token is
// older than the highest token it has seen, which is what makes a stalled
// worker harmless after its lease expired.
type GuardedStore struct {
	rdb *redis.Client
}

// NewGuardedStore constructs the fencing-aware store.
func NewGuardedStore(rdb *redis.Client) *GuardedStore {
	return &GuardedStore{rdb: rdb}
}

// Write applies state only if token is at least the highest token observed.
func (s *GuardedStore) Write(ctx context.Context, name string, token int64, state string) (bool, error) {
	n, err := fencedWriteScript.Run(ctx, s.rdb, []string{storeKey(name)}, token, state).Int64()
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

// State returns the last accepted state and its fencing token.
func (s *GuardedStore) State(ctx context.Context, name string) (string, int64, error) {
	vals, err := s.rdb.HMGet(ctx, storeKey(name), "state", "fencing").Result()
	if err != nil {
		return "", 0, err
	}
	state, _ := vals[0].(string)
	var token int64
	if len(vals) > 1 && vals[1] != nil {
		if s, ok := vals[1].(string); ok {
			token, _ = strconv.ParseInt(s, 10, 64)
		}
	}
	return state, token, nil
}

func leaseKey(name string) string { return "throttle:lease:" + name }
func fenceKey(name string) string { return "throttle:fence:" + name }
func storeKey(name string) string { return "throttle:store:" + name }
