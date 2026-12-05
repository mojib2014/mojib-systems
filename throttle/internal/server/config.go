package server

import (
	"os"
	"strconv"
	"strings"
	"time"
)

// Config is the runtime configuration for the Throttle service.
type Config struct {
	HTTPAddr         string
	GRPCAddr         string
	RedisAddr        string
	RedisPassword    string
	RedisDB          int
	DefaultAlgorithm string
	FailMode         string
	RedlockAddrs     []string
	LeaseRedisAddr   string
	// RedisTimeout bounds dial/read/write/pool waits. Zero keeps go-redis
	// defaults; production limiters should set a short value so fail-open is
	// fast rather than waiting on a hung connection.
	RedisTimeout time.Duration
	// RedisMaxRetries overrides go-redis retries. -1 disables retries.
	RedisMaxRetries int
}

// ConfigFromEnv reads the environment with safe local defaults.
func ConfigFromEnv() Config {
	db, _ := strconv.Atoi(envOr("THROTTLE_REDIS_DB", "0"))
	timeoutMS, _ := strconv.Atoi(envOr("THROTTLE_REDIS_TIMEOUT_MS", "0"))
	maxRetries, _ := strconv.Atoi(envOr("THROTTLE_REDIS_MAX_RETRIES", "0"))
	return Config{
		HTTPAddr:         envOr("THROTTLE_HTTP_ADDR", ":8080"),
		GRPCAddr:         envOr("THROTTLE_GRPC_ADDR", ":9090"),
		RedisAddr:        envOr("THROTTLE_REDIS_ADDR", "127.0.0.1:6379"),
		RedisPassword:    os.Getenv("THROTTLE_REDIS_PASSWORD"),
		RedisDB:          db,
		DefaultAlgorithm: envOr("THROTTLE_DEFAULT_ALGORITHM", "sliding_window_counter"),
		FailMode:         envOr("THROTTLE_FAIL_MODE", "open"),
		RedlockAddrs:     splitAddrs(os.Getenv("THROTTLE_REDLOCK_ADDRS")),
		LeaseRedisAddr:   envOr("THROTTLE_LEASE_REDIS_ADDR", "127.0.0.1:6379"),
		RedisTimeout:     time.Duration(timeoutMS) * time.Millisecond,
		RedisMaxRetries:  maxRetries,
	}
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func splitAddrs(s string) []string {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
