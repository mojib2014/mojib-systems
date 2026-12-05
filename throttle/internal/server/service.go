package server

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/mojibmohammad/mojib-systems/throttle/internal/lock"
	"github.com/mojibmohammad/mojib-systems/throttle/internal/redisalgo"
	"github.com/redis/go-redis/v9"
)

// Service is the transport-independent core shared by HTTP and gRPC.
type Service struct {
	limiter    *redisalgo.Limiter
	lease      *lock.FencedLease
	store      *lock.GuardedStore
	redlock    *lock.Redlock
	defaultAlg redisalgo.Algorithm
	failOpen   bool
	metrics    *Metrics

	limiterClient *redis.Client
	leaseClient   *redis.Client
	redlockNodes  []*redis.Client
}

// CheckInput is one admission request.
type CheckInput struct {
	Key       string
	Limit     int64
	WindowMS  int64
	Algorithm string
	Cost      int64
}

// CheckOutput is one admission decision.
type CheckOutput struct {
	Allowed      bool
	Remaining    int64
	ResetAfterMS int64
	Algorithm    string
	Degraded     bool
}

// LockInput covers acquire/release for both lock kinds.
type LockInput struct {
	Name  string
	TTLMS int64
	Kind  string
	Token int64
	Value string
}

// LockOutput is the result of an acquire or release.
type LockOutput struct {
	OK    bool
	Kind  string
	Token int64
	Value string
}

// NewService builds the service and its Redis connections.
func NewService(cfg Config) (*Service, error) {
	alg, err := redisalgo.ParseAlgorithm(cfg.DefaultAlgorithm)
	if err != nil {
		return nil, err
	}
	if cfg.FailMode != "open" && cfg.FailMode != "closed" {
		return nil, fmt.Errorf("fail mode must be open or closed, got %q", cfg.FailMode)
	}

	limiterClient := newRedisClient(cfg, cfg.RedisAddr)
	leaseAddr := cfg.LeaseRedisAddr
	if leaseAddr == "" {
		leaseAddr = cfg.RedisAddr
	}
	leaseClient := limiterClient
	if leaseAddr != cfg.RedisAddr {
		leaseClient = newRedisClient(cfg, leaseAddr)
	}

	s := &Service{
		limiter:       redisalgo.New(limiterClient),
		lease:         lock.NewFencedLease(leaseClient),
		store:         lock.NewGuardedStore(leaseClient),
		defaultAlg:    alg,
		failOpen:      cfg.FailMode == "open",
		metrics:       &Metrics{},
		limiterClient: limiterClient,
		leaseClient:   leaseClient,
	}

	if len(cfg.RedlockAddrs) > 0 {
		nodes := make([]*redis.Client, 0, len(cfg.RedlockAddrs))
		for _, addr := range cfg.RedlockAddrs {
			nodes = append(nodes, newRedisClient(cfg, addr))
		}
		s.redlockNodes = nodes
		s.redlock = lock.NewRedlock(nodes)
	}
	return s, nil
}

func newRedisClient(cfg Config, addr string) *redis.Client {
	opts := &redis.Options{
		Addr:     addr,
		Password: cfg.RedisPassword,
		DB:       cfg.RedisDB,
	}
	if cfg.RedisTimeout > 0 {
		opts.DialTimeout = cfg.RedisTimeout
		opts.ReadTimeout = cfg.RedisTimeout
		opts.WriteTimeout = cfg.RedisTimeout
		opts.PoolTimeout = cfg.RedisTimeout
	}
	if cfg.RedisMaxRetries != 0 {
		opts.MaxRetries = cfg.RedisMaxRetries
	}
	return redis.NewClient(opts)
}

// Close releases Redis connections.
func (s *Service) Close() error {
	var first error
	if s.limiterClient != nil {
		if err := s.limiterClient.Close(); err != nil {
			first = err
		}
	}
	if s.leaseClient != nil && s.leaseClient != s.limiterClient {
		if err := s.leaseClient.Close(); err != nil && first == nil {
			first = err
		}
	}
	for _, n := range s.redlockNodes {
		if err := n.Close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}

// Metrics exposes counters to the HTTP layer.
func (s *Service) Metrics() *Metrics { return s.metrics }

// Check makes one admission decision, applying the configured fail mode.
func (s *Service) Check(ctx context.Context, in CheckInput) (CheckOutput, error) {
	alg := s.defaultAlg
	if in.Algorithm != "" {
		parsed, err := redisalgo.ParseAlgorithm(in.Algorithm)
		if err != nil {
			return CheckOutput{}, err
		}
		alg = parsed
	}
	window := time.Duration(in.WindowMS) * time.Millisecond
	if window <= 0 {
		window = time.Second
	}
	limit := in.Limit
	if limit <= 0 {
		limit = 100
	}
	opts := make([]redisalgo.Option, 0, 1)
	if in.Cost > 0 {
		opts = append(opts, redisalgo.WithCost(in.Cost))
	}

	d, err := s.limiter.Allow(ctx, alg, in.Key, limit, window, opts...)
	s.metrics.Requests.Add(1)
	if err != nil {
		s.metrics.Errors.Add(1)
		if s.failOpen {
			s.metrics.FailOpen.Add(1)
			return CheckOutput{Allowed: true, Algorithm: string(alg), Degraded: true}, nil
		}
		s.metrics.FailClosed.Add(1)
		return CheckOutput{Allowed: false, Algorithm: string(alg), Degraded: true}, nil
	}
	if d.Allowed {
		s.metrics.Allowed.Add(1)
	} else {
		s.metrics.Denied.Add(1)
	}
	return CheckOutput{
		Allowed:      d.Allowed,
		Remaining:    d.Remaining,
		ResetAfterMS: d.ResetAfter.Milliseconds(),
		Algorithm:    string(alg),
	}, nil
}

// AcquireLock acquires either a fencing lease or a Redlock.
func (s *Service) AcquireLock(ctx context.Context, in LockInput) (LockOutput, error) {
	kind := in.Kind
	if kind == "" {
		kind = "lease"
	}
	ttl := time.Duration(in.TTLMS) * time.Millisecond
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	switch kind {
	case "lease":
		token, ok, err := s.lease.Acquire(ctx, in.Name, ttl)
		if err != nil {
			return LockOutput{}, err
		}
		if ok {
			s.metrics.LocksHeld.Add(1)
		}
		return LockOutput{OK: ok, Kind: kind, Token: token}, nil
	case "redlock":
		if s.redlock == nil {
			return LockOutput{}, errors.New("redlock is not configured")
		}
		value, ok, err := s.redlock.Acquire(ctx, in.Name, ttl)
		if err != nil {
			return LockOutput{}, err
		}
		if ok {
			s.metrics.LocksHeld.Add(1)
		}
		return LockOutput{OK: ok, Kind: kind, Value: value}, nil
	default:
		return LockOutput{}, fmt.Errorf("unknown lock kind %q", kind)
	}
}

// ReleaseLock releases either lock kind.
func (s *Service) ReleaseLock(ctx context.Context, in LockInput) (LockOutput, error) {
	kind := in.Kind
	if kind == "" {
		kind = "lease"
	}
	switch kind {
	case "lease":
		ok, err := s.lease.Release(ctx, in.Name, in.Token)
		if err != nil {
			return LockOutput{}, err
		}
		if ok {
			s.metrics.LocksHeld.Add(-1)
		}
		return LockOutput{OK: ok, Kind: kind}, nil
	case "redlock":
		if s.redlock == nil {
			return LockOutput{}, errors.New("redlock is not configured")
		}
		if err := s.redlock.Release(ctx, in.Name, in.Value); err != nil {
			return LockOutput{}, err
		}
		s.metrics.LocksHeld.Add(-1)
		return LockOutput{OK: true, Kind: kind}, nil
	default:
		return LockOutput{}, fmt.Errorf("unknown lock kind %q", kind)
	}
}

// FencedWrite applies state behind the fencing guard.
func (s *Service) FencedWrite(ctx context.Context, name string, token int64, state string) (bool, error) {
	return s.store.Write(ctx, name, token, state)
}

// LockState returns the last accepted state and its token.
func (s *Service) LockState(ctx context.Context, name string) (string, int64, error) {
	return s.store.State(ctx, name)
}

// Health checks Redis reachability.
func (s *Service) Health(ctx context.Context) (bool, string) {
	if err := s.limiter.Ping(ctx); err != nil {
		return false, err.Error()
	}
	return true, "ok"
}
