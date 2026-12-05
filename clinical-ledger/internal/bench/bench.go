// Package bench measures the ledger's sustained ingest rate, end-to-end
// projection latency, duplicate suppression and blue-green rebuild time.
package bench

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/app"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/config"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/event"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/kafka"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/projector"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/rebuild"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/store"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/synthetic"
)

// Options configures one benchmark run.
type Options struct {
	Config   config.Config
	OutPath  string
	JSONPath string
}

// Result is the machine-readable benchmark report.
type Result struct {
	StartedAt            time.Time          `json:"startedAt"`
	Database             string             `json:"database"`
	Topic                string             `json:"topic"`
	TargetRate           int                `json:"targetRatePerMin"`
	TargetReports        int                `json:"targetReports"`
	ConfiguredDuration   time.Duration      `json:"configuredDurationNs"`
	ProduceDuration      time.Duration      `json:"produceDurationNs"`
	TotalDuration        time.Duration      `json:"totalDurationNs"`
	WaitDuration         time.Duration      `json:"waitDurationNs"`
	ProducedReports      int                `json:"producedReports"`
	ProducedRecords      int                `json:"producedRecords"`
	DuplicateRecords     int                `json:"duplicateRecords"`
	SuppressedDuplicates int64              `json:"suppressedDuplicates"`
	V1Reports            int                `json:"v1Reports"`
	SeverityChanges      int                `json:"severityChanges"`
	ExpectedEvents       int64              `json:"expectedEvents"`
	IngestRecordsPerSec  float64            `json:"ingestRecordsPerSec"`
	ReportsPerMin        float64            `json:"reportsPerMin"`
	Counts               store.Counts       `json:"counts"`
	Latency              store.LatencyStats `json:"latency"`
	Rebuild              rebuild.Result     `json:"rebuild"`
	RebuildReads         int64              `json:"rebuildReads"`
	RebuildReadErrors    int64              `json:"rebuildReadErrors"`
	ActiveSchemaAfter    string             `json:"activeSchemaAfter"`
	ProjectionConsistent bool               `json:"projectionConsistent"`
}

type produceResult struct {
	reports    int
	records    int
	duplicates int
	v1         int
	changes    int
}

// Run executes the full benchmark: produce at the configured rate, wait for the
// live projection to catch up, measure e2e latency, then rebuild blue-green
// while a reader loop keeps querying the active projection.
func Run(ctx context.Context, opts Options) (Result, error) {
	cfg := opts.Config
	if cfg.BenchDB == "" {
		cfg.BenchDB = "trial_bench"
	}
	if cfg.BenchTopic == "" {
		cfg.BenchTopic = "clinical.bench.events"
	}
	if cfg.BenchRate <= 0 {
		return Result{}, fmt.Errorf("bench rate must be > 0")
	}
	if cfg.BenchDuration <= 0 {
		return Result{}, fmt.Errorf("bench duration must be > 0")
	}

	res := Result{
		StartedAt:          time.Now().UTC(),
		Database:           cfg.BenchDB,
		TargetRate:         cfg.BenchRate,
		TargetReports:      int(float64(cfg.BenchRate) * cfg.BenchDuration.Minutes()),
		ConfiguredDuration: cfg.BenchDuration,
	}

	if err := store.CreateDatabase(ctx, cfg.PostgresDSN, cfg.BenchDB); err != nil {
		return res, fmt.Errorf("create bench database %q: %w", cfg.BenchDB, err)
	}
	runID := time.Now().UnixNano()
	topic := fmt.Sprintf("%s.%d", cfg.BenchTopic, runID)
	dlqTopic := topic + ".dlq"
	benchCfg := cfg
	benchCfg.PostgresDSN = store.WithDatabase(cfg.PostgresDSN, cfg.BenchDB)
	benchCfg.Topic = topic
	benchCfg.DLQTopic = dlqTopic
	benchCfg.Group = fmt.Sprintf("clinical-ledger-bench-%d", runID)
	benchCfg.TransactionalID = fmt.Sprintf("clinical-ledger-bench-producer-%d", runID)
	res.Topic = topic

	rt, err := app.Bootstrap(ctx, benchCfg, true)
	if err != nil {
		return res, fmt.Errorf("bootstrap bench runtime: %w", err)
	}
	defer rt.Close()

	if err := rt.Store.ResetAll(ctx); err != nil {
		return res, fmt.Errorf("reset bench store: %w", err)
	}

	proj, err := projector.New(projector.Options{
		Brokers: benchCfg.Brokers, Topic: benchCfg.Topic, DLQTopic: benchCfg.DLQTopic,
		Group: benchCfg.Group, Store: rt.Store, SchemaRegistry: rt.SR, DLQ: rt.DLQ,
		Admin: rt.Admin, Metrics: rt.Metrics, DedupTTL: benchCfg.DedupTTL,
		LagInterval: benchCfg.LagInterval,
	})
	if err != nil {
		return res, err
	}
	projCtx, projCancel := context.WithCancel(ctx)
	projDone := make(chan struct{})
	go func() {
		defer close(projDone)
		if err := proj.Run(projCtx); err != nil {
			slog.Error("bench projector stopped", "err", err)
		}
	}()
	defer func() {
		projCancel()
		<-projDone
		proj.Close()
	}()

	slog.Info("bench producing", "topic", topic, "reports_per_min", cfg.BenchRate, "duration", cfg.BenchDuration)
	produceStart := time.Now()
	prodRes, err := produce(ctx, rt.Producer, cfg, res.TargetReports)
	produceDuration := time.Since(produceStart)
	if err != nil {
		return res, fmt.Errorf("produce: %w", err)
	}
	res.ProducedReports = prodRes.reports
	res.ProducedRecords = prodRes.records
	res.DuplicateRecords = prodRes.duplicates
	res.V1Reports = prodRes.v1
	res.SeverityChanges = prodRes.changes
	res.ProduceDuration = produceDuration
	if produceDuration > 0 {
		res.IngestRecordsPerSec = float64(prodRes.records) / produceDuration.Seconds()
		res.ReportsPerMin = float64(prodRes.reports) / produceDuration.Minutes()
	}
	res.ExpectedEvents = int64(prodRes.reports + prodRes.changes)

	waitStart := time.Now()
	if err := waitForProjection(ctx, rt.Store, res.ExpectedEvents, 2*time.Minute); err != nil {
		return res, err
	}
	res.WaitDuration = time.Since(waitStart)

	before, err := rt.Store.Counts(ctx)
	if err != nil {
		return res, err
	}
	res.Counts = before
	res.SuppressedDuplicates = int64(res.ProducedRecords) - before.EventLog
	if lat, err := rt.Store.ProjectionLatency(ctx, res.StartedAt); err != nil {
		return res, err
	} else {
		res.Latency = lat
	}

	activeBefore, err := rt.Store.ActiveSchema(ctx)
	if err != nil {
		return res, err
	}
	slog.Info("bench rebuilding", "active", activeBefore, "events", before.EventLog)

	var reads, readErrors int64
	readCtx, readCancel := context.WithCancel(ctx)
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-readCtx.Done():
				return
			case <-ticker.C:
				active, err := rt.Store.ActiveSchema(readCtx)
				if err != nil {
					if readCtx.Err() == nil {
						atomic.AddInt64(&readErrors, 1)
					}
					continue
				}
				if _, err := rt.Store.ListAdverseEvents(readCtx, active, 20); err != nil {
					if readCtx.Err() == nil {
						atomic.AddInt64(&readErrors, 1)
					}
					continue
				}
				atomic.AddInt64(&reads, 1)
			}
		}
	}()

	rb := rebuild.New(rebuild.Options{
		Brokers: benchCfg.Brokers, Topic: benchCfg.Topic, Store: rt.Store,
		SchemaRegistry: rt.SR, Metrics: rt.Metrics, Batch: cfg.RebuildBatch,
		Timeout: cfg.RebuildTimeout,
	})
	rebuildRes, rebuildErr := rb.Run(ctx)
	readCancel()
	<-readDone
	if rebuildErr != nil {
		return res, fmt.Errorf("rebuild: %w", rebuildErr)
	}
	res.Rebuild = rebuildRes
	res.RebuildReads = atomic.LoadInt64(&reads)
	res.RebuildReadErrors = atomic.LoadInt64(&readErrors)
	res.ActiveSchemaAfter, err = rt.Store.ActiveSchema(ctx)
	if err != nil {
		return res, err
	}
	after, err := rt.Store.Counts(ctx)
	if err != nil {
		return res, err
	}
	res.Counts = after
	res.TotalDuration = time.Since(res.StartedAt)
	res.ProjectionConsistent = after.ProjectionA == after.ProjectionB && res.ActiveSchemaAfter == rebuildRes.ToSchema

	if err := writeOutputs(opts, res); err != nil {
		return res, err
	}
	if !res.ProjectionConsistent {
		return res, fmt.Errorf("projection not consistent after rebuild: active=%s a=%d b=%d",
			res.ActiveSchemaAfter, after.ProjectionA, after.ProjectionB)
	}
	slog.Info("bench complete", "events", after.EventLog, "p99_ms", res.Latency.P99,
		"rebuild_ms", res.Rebuild.Duration.Milliseconds(), "reads", res.RebuildReads)
	return res, nil
}

func produce(ctx context.Context, prod *kafka.Producer, cfg config.Config, target int) (produceResult, error) {
	var res produceResult
	if target <= 0 {
		return res, fmt.Errorf("target must be > 0")
	}
	gen := synthetic.New(cfg.Seed)
	rng := rand.New(rand.NewSource(cfg.Seed ^ 0x5DEECE66D))
	recent := make([]event.Reported, 0, 2048)

	const tick = 100 * time.Millisecond
	perTick := float64(cfg.BenchRate) / 600.0
	acc := 0.0
	var batch []*kgo.Record

	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		if err := prod.ProduceBatch(ctx, batch); err != nil {
			return err
		}
		res.records += len(batch)
		batch = batch[:0]
		return nil
	}

	ticker := time.NewTicker(tick)
	defer ticker.Stop()
	for res.reports < target {
		select {
		case <-ctx.Done():
			return res, ctx.Err()
		case <-ticker.C:
		}
		acc += perTick
		n := int(acc)
		acc -= float64(n)
		if n > target-res.reports {
			n = target - res.reports
		}
		for i := 0; i < n; i++ {
			now := time.Now()
			r := gen.Reported(now)
			useV1 := rng.Float64() < cfg.V1Rate
			rec, err := prod.RecordReported(r, useV1)
			if err != nil {
				return res, err
			}
			batch = append(batch, rec)
			res.reports++
			if useV1 {
				res.v1++
			}
			if rng.Float64() < cfg.DuplicateRate {
				dup, err := prod.RecordReported(r, useV1)
				if err != nil {
					return res, err
				}
				batch = append(batch, dup)
				res.duplicates++
			}
			if rng.Float64() < cfg.ChangeRate && len(recent) > 0 {
				base := recent[rng.Intn(len(recent))]
				sc := gen.SeverityChanged(base, now)
				srec, err := prod.RecordSeverityChanged(sc)
				if err != nil {
					return res, err
				}
				batch = append(batch, srec)
				res.changes++
			}
			recent = append(recent, r)
			if len(recent) > 2048 {
				recent = recent[len(recent)-2048:]
			}
			if len(batch) >= 500 {
				if err := flush(); err != nil {
					return res, err
				}
			}
		}
		if err := flush(); err != nil {
			return res, err
		}
	}
	if err := flush(); err != nil {
		return res, err
	}
	return res, nil
}

func waitForProjection(ctx context.Context, st *store.Store, expected int64, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		counts, err := st.Counts(ctx)
		if err == nil && counts.EventLog >= expected {
			return nil
		}
		if time.Now().After(deadline) {
			if err != nil {
				return fmt.Errorf("wait for projection: %w", err)
			}
			return fmt.Errorf("projection did not catch up: event_log=%d expected=%d", counts.EventLog, expected)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func writeOutputs(opts Options, res Result) error {
	if opts.JSONPath != "" {
		b, err := json.MarshalIndent(res, "", "  ")
		if err != nil {
			return err
		}
		if err := writeFile(opts.JSONPath, b); err != nil {
			return err
		}
	}
	if opts.OutPath != "" {
		if err := writeFile(opts.OutPath, []byte(renderMarkdown(res))); err != nil {
			return err
		}
	}
	return nil
}

func writeFile(path string, b []byte) error {
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	return os.WriteFile(path, b, 0o644)
}

func renderMarkdown(res Result) string {
	var b strings.Builder
	fmt.Fprintf(&b, "# Clinical Trial Event Ledger — Benchmark Results\n\n")
	fmt.Fprintf(&b, "Synthetic data only. This is a portfolio project and is **not** HIPAA certified.\n\n")
	fmt.Fprintf(&b, "Generated: `%s`\n\n", res.StartedAt.UTC().Format(time.RFC3339))
	fmt.Fprintf(&b, "## Run\n\n")
	fmt.Fprintf(&b, "| Metric | Value |\n|---|---|\n")
	fmt.Fprintf(&b, "| Target | %d reports/min for %s |\n", res.TargetRate, res.ConfiguredDuration)
	fmt.Fprintf(&b, "| Database | `%s` |\n", res.Database)
	fmt.Fprintf(&b, "| Topic | `%s` |\n", res.Topic)
	fmt.Fprintf(&b, "| Reports produced | %d |\n", res.ProducedReports)
	fmt.Fprintf(&b, "| Records produced | %d |\n", res.ProducedRecords)
	fmt.Fprintf(&b, "| Duplicate records injected | %d |\n", res.DuplicateRecords)
	fmt.Fprintf(&b, "| Duplicate records suppressed | %d |\n", res.SuppressedDuplicates)
	fmt.Fprintf(&b, "| v1 reports (upcast to status=open) | %d |\n", res.V1Reports)
	fmt.Fprintf(&b, "| Severity-change events | %d |\n", res.SeverityChanges)
	fmt.Fprintf(&b, "| Produce duration | %s |\n", res.ProduceDuration.Round(time.Millisecond))
	fmt.Fprintf(&b, "| Ingest rate | %.1f records/s (%.0f reports/min) |\n", res.IngestRecordsPerSec, res.ReportsPerMin)
	fmt.Fprintf(&b, "| Unique events applied | %d |\n", res.Counts.EventLog)
	fmt.Fprintf(&b, "| Dedup rows | %d |\n", res.Counts.ProcessedEvents)
	fmt.Fprintf(&b, "| Active projection rows | %d |\n", res.Counts.ProjectionA)
	fmt.Fprintf(&b, "| Projection catch-up wait | %s |\n", res.WaitDuration.Round(time.Millisecond))
	fmt.Fprintf(&b, "\n## End-to-end latency\n\n")
	fmt.Fprintf(&b, "Measured from `occurred_at` to `projected_at` in the audit log.\n\n")
	fmt.Fprintf(&b, "| p50 | p95 | p99 | max |\n|---|---|---|---|\n")
	fmt.Fprintf(&b, "| %.2f ms | %.2f ms | %.2f ms | %.2f ms |\n", res.Latency.P50, res.Latency.P95, res.Latency.P99, res.Latency.Max)
	fmt.Fprintf(&b, "\n## Blue-green rebuild\n\n")
	fmt.Fprintf(&b, "| Metric | Value |\n|---|---|\n")
	fmt.Fprintf(&b, "| Rebuild duration | %s |\n", res.Rebuild.Duration.Round(time.Millisecond))
	fmt.Fprintf(&b, "| Records replayed | %d |\n", res.Rebuild.Events)
	fmt.Fprintf(&b, "| Schema swap | `%s` -> `%s` |\n", res.Rebuild.FromSchema, res.Rebuild.ToSchema)
	fmt.Fprintf(&b, "| Final offset | %d |\n", res.Rebuild.FinalOffset)
	fmt.Fprintf(&b, "| Reads during rebuild | %d |\n", res.RebuildReads)
	fmt.Fprintf(&b, "| Read errors during rebuild | %d |\n", res.RebuildReadErrors)
	fmt.Fprintf(&b, "| Projection consistent after swap | %v |\n", res.ProjectionConsistent)
	fmt.Fprintf(&b, "| Active schema after swap | `%s` |\n", res.ActiveSchemaAfter)
	fmt.Fprintf(&b, "\nA consumer-group offset lag of 1 per trailing Kafka transaction control marker is normal: `read_committed` consumers never receive those markers. The second-based projection lag is the operational signal.\n")
	return b.String()
}
