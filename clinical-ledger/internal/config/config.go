// Package config reads the ledger's environment configuration.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config is the complete runtime configuration.
type Config struct {
	Brokers           []string
	Topic             string
	DLQTopic          string
	Group             string
	TransactionalID   string
	SchemaRegistryURL string
	PostgresDSN       string
	HTTPAddr          string

	DedupTTL       time.Duration
	LagInterval    time.Duration
	RebuildBatch   int
	RebuildTimeout time.Duration

	ThrottleURL      string
	ThrottleLimit    int64
	ThrottleWindowMS int64
	ThrottleFailOpen bool

	BenchDB       string
	BenchTopic    string
	BenchRate     int
	BenchDuration time.Duration
	DuplicateRate float64
	V1Rate        float64
	ChangeRate    float64
	Seed          int64
}

// FromEnv builds a Config from LEDGER_* variables.
func FromEnv() (Config, error) {
	c := Config{
		Brokers:           split(os.Getenv("LEDGER_KAFKA_BROKERS"), "localhost:9092"),
		Topic:             env("LEDGER_TOPIC", "clinical.events"),
		DLQTopic:          env("LEDGER_DLQ_TOPIC", "clinical.events.dlq"),
		Group:             env("LEDGER_GROUP", "clinical-ledger-projector"),
		TransactionalID:   env("LEDGER_TX_ID", "clinical-ledger-producer"),
		SchemaRegistryURL: env("LEDGER_SCHEMA_REGISTRY", "http://localhost:8081"),
		PostgresDSN:       env("LEDGER_POSTGRES_DSN", "postgres://trial:trial@localhost:5432/trial?sslmode=disable"),
		HTTPAddr:          env("LEDGER_HTTP_ADDR", ":8090"),
		DedupTTL:          168 * time.Hour,
		LagInterval:       time.Second,
		RebuildBatch:      500,
		RebuildTimeout:    10 * time.Minute,
		ThrottleURL:       os.Getenv("LEDGER_THROTTLE_URL"),
		ThrottleLimit:     1000,
		ThrottleWindowMS:  60000,
		ThrottleFailOpen:  true,
		BenchDB:           env("LEDGER_BENCH_DB", "trial_bench"),
		BenchTopic:        env("LEDGER_BENCH_TOPIC", "clinical.bench.events"),
		BenchRate:         10000,
		BenchDuration:     60 * time.Second,
		DuplicateRate:     0.01,
		V1Rate:            0.10,
		ChangeRate:        0.05,
		Seed:              42,
	}
	var err error
	if c.DedupTTL, err = durationEnv("LEDGER_DEDUP_TTL", c.DedupTTL); err != nil {
		return c, err
	}
	if c.LagInterval, err = durationEnv("LEDGER_LAG_INTERVAL", c.LagInterval); err != nil {
		return c, err
	}
	if c.RebuildTimeout, err = durationEnv("LEDGER_REBUILD_TIMEOUT", c.RebuildTimeout); err != nil {
		return c, err
	}
	if c.BenchDuration, err = durationEnv("LEDGER_BENCH_DURATION", c.BenchDuration); err != nil {
		return c, err
	}
	if c.RebuildBatch, err = intEnv("LEDGER_REBUILD_BATCH", c.RebuildBatch); err != nil {
		return c, err
	}
	if c.BenchRate, err = intEnv("LEDGER_BENCH_RATE", c.BenchRate); err != nil {
		return c, err
	}
	if c.ThrottleLimit, err = int64Env("LEDGER_THROTTLE_LIMIT", c.ThrottleLimit); err != nil {
		return c, err
	}
	if c.ThrottleWindowMS, err = int64Env("LEDGER_THROTTLE_WINDOW_MS", c.ThrottleWindowMS); err != nil {
		return c, err
	}
	if v := os.Getenv("LEDGER_THROTTLE_FAIL_OPEN"); v != "" {
		c.ThrottleFailOpen, err = strconv.ParseBool(v)
		if err != nil {
			return c, fmt.Errorf("LEDGER_THROTTLE_FAIL_OPEN: %w", err)
		}
	}
	if c.Seed, err = int64Env("LEDGER_SEED", c.Seed); err != nil {
		return c, err
	}
	if c.DuplicateRate, err = floatEnv("LEDGER_DUP_RATE", c.DuplicateRate); err != nil {
		return c, err
	}
	if c.V1Rate, err = floatEnv("LEDGER_V1_RATE", c.V1Rate); err != nil {
		return c, err
	}
	if c.ChangeRate, err = floatEnv("LEDGER_CHANGE_RATE", c.ChangeRate); err != nil {
		return c, err
	}
	if c.BenchRate <= 0 {
		return c, fmt.Errorf("LEDGER_BENCH_RATE must be > 0")
	}
	return c, nil
}

func env(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func split(v, def string) []string {
	v = env("LEDGER_KAFKA_BROKERS", def)
	parts := strings.Split(v, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	if len(out) == 0 {
		out = []string{def}
	}
	return out
}

func durationEnv(key string, def time.Duration) (time.Duration, error) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return def, fmt.Errorf("%s: %w", key, err)
	}
	return d, nil
}

func intEnv(key string, def int) (int, error) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return def, fmt.Errorf("%s: %w", key, err)
	}
	return n, nil
}

func int64Env(key string, def int64) (int64, error) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def, nil
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return def, fmt.Errorf("%s: %w", key, err)
	}
	return n, nil
}

func floatEnv(key string, def float64) (float64, error) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def, nil
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return def, fmt.Errorf("%s: %w", key, err)
	}
	if f < 0 || f > 1 {
		return def, fmt.Errorf("%s must be between 0 and 1", key)
	}
	return f, nil
}
