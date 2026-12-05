package lock

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func requireIntegration(t *testing.T) {
	t.Helper()
	if os.Getenv("THROTTLE_INTEGRATION") != "1" {
		t.Skip("set THROTTLE_INTEGRATION=1 to run Redis integration tests")
	}
}

func redisClient(t *testing.T, addr string) *redis.Client {
	t.Helper()
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Fatalf("redis unavailable at %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = rdb.Close() })
	return rdb
}

func uniqueName(t *testing.T) string {
	return fmt.Sprintf("test-%s-%d", t.Name(), time.Now().UnixNano())
}

func TestFencedLeaseRejectsStaleHolder(t *testing.T) {
	requireIntegration(t)
	ctx := context.Background()
	rdb := redisClient(t, "127.0.0.1:6379")
	lease := NewFencedLease(rdb)
	store := NewGuardedStore(rdb)
	name := uniqueName(t)

	token1, ok, err := lease.Acquire(ctx, name, 60*time.Millisecond)
	if err != nil || !ok {
		t.Fatalf("first acquire: ok=%v err=%v", ok, err)
	}

	if _, ok, _ := lease.Acquire(ctx, name, 60*time.Millisecond); ok {
		t.Fatal("second acquire must fail while the lease is live")
	}

	time.Sleep(100 * time.Millisecond)

	token2, ok, err := lease.Acquire(ctx, name, 2*time.Second)
	if err != nil || !ok {
		t.Fatalf("re-acquire after expiry: ok=%v err=%v", ok, err)
	}
	if token2 <= token1 {
		t.Fatalf("fencing token must increase: %d -> %d", token1, token2)
	}

	// The fresh holder writes first, establishing the high-water mark.
	accepted, err := store.Write(ctx, name, token2, "fresh-write")
	if err != nil {
		t.Fatalf("fresh write: %v", err)
	}
	if !accepted {
		t.Fatal("current fencing token must be accepted")
	}

	// The stalled first holder wakes up and tries to write with its old token.
	accepted, err = store.Write(ctx, name, token1, "stale-write")
	if err != nil {
		t.Fatalf("stale write: %v", err)
	}
	if accepted {
		t.Fatal("stale fencing token must be rejected")
	}

	state, token, err := store.State(ctx, name)
	if err != nil {
		t.Fatalf("state: %v", err)
	}
	if state != "fresh-write" || token != token2 {
		t.Fatalf("state=%q token=%d, want fresh-write/%d", state, token, token2)
	}
}

func newRedlock(t *testing.T) *Redlock {
	t.Helper()
	addrs := []string{"127.0.0.1:6381", "127.0.0.1:6382", "127.0.0.1:6383"}
	clients := make([]*redis.Client, 0, len(addrs))
	for _, addr := range addrs {
		clients = append(clients, redisClient(t, addr))
	}
	return NewRedlock(clients)
}

func TestRedlockAcquireRelease(t *testing.T) {
	requireIntegration(t)
	ctx := context.Background()
	rl := newRedlock(t)
	name := uniqueName(t)

	value, ok, err := rl.Acquire(ctx, name, 2*time.Second)
	if err != nil || !ok {
		t.Fatalf("acquire: ok=%v err=%v", ok, err)
	}
	if _, ok, _ := rl.Acquire(ctx, name, 2*time.Second); ok {
		t.Fatal("second acquire must fail")
	}
	if err := rl.Release(ctx, name, value); err != nil {
		t.Fatalf("release: %v", err)
	}
	if _, ok, _ := rl.Acquire(ctx, name, 2*time.Second); !ok {
		t.Fatal("acquire after release must succeed")
	}
}

func TestRedlockStalledHolderOverlaps(t *testing.T) {
	requireIntegration(t)
	ctx := context.Background()
	rl := newRedlock(t)
	name := uniqueName(t)

	if _, ok, _ := rl.Acquire(ctx, name, 60*time.Millisecond); !ok {
		t.Fatal("first acquire failed")
	}
	time.Sleep(100 * time.Millisecond)
	if _, ok, _ := rl.Acquire(ctx, name, 2*time.Second); !ok {
		t.Fatal("second acquire after TTL expiry should succeed")
	}
	// Both holders now believe they hold the lock. That is the hazard a fencing
	// token exists to neutralize.
}

func TestRedlockSafeReleaseDoesNotDeleteNewHolder(t *testing.T) {
	requireIntegration(t)
	ctx := context.Background()
	rl := newRedlock(t)
	name := uniqueName(t)

	staleValue, ok, _ := rl.Acquire(ctx, name, 60*time.Millisecond)
	if !ok {
		t.Fatal("first acquire failed")
	}
	time.Sleep(100 * time.Millisecond)
	if _, ok, _ := rl.Acquire(ctx, name, 2*time.Second); !ok {
		t.Fatal("second acquire failed")
	}

	if err := rl.Release(ctx, name, staleValue); err != nil {
		t.Fatalf("stale release: %v", err)
	}
	if _, ok, _ := rl.Acquire(ctx, name, 2*time.Second); ok {
		t.Fatal("safe release must not free the new holder's lock")
	}
}

func TestRedlockNaiveReleaseDeletesNewHolder(t *testing.T) {
	requireIntegration(t)
	ctx := context.Background()
	rl := newRedlock(t)
	name := uniqueName(t)

	if _, ok, _ := rl.Acquire(ctx, name, 60*time.Millisecond); !ok {
		t.Fatal("first acquire failed")
	}
	time.Sleep(100 * time.Millisecond)
	if _, ok, _ := rl.Acquire(ctx, name, 2*time.Second); !ok {
		t.Fatal("second acquire failed")
	}

	if err := rl.ReleaseNaive(ctx, name); err != nil {
		t.Fatalf("naive release: %v", err)
	}
	if _, ok, _ := rl.Acquire(ctx, name, 2*time.Second); !ok {
		t.Fatal("naive release should have deleted the new holder's lock")
	}
}
