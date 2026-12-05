package projector_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/app"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/config"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/event"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/kafka"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/projector"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/store"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/synthetic"
)

// TestConsumerCrashRecovery stops the projector after a committed batch, produces
// more events plus a duplicate while it is down, then restarts the same consumer
// group and asserts that no event is lost and the duplicate is suppressed.
func TestConsumerCrashRecovery(t *testing.T) {
	if os.Getenv("LEDGER_INTEGRATION") != "1" {
		t.Skip("set LEDGER_INTEGRATION=1 to run the Kafka/Postgres crash test")
	}
	cfg, err := config.FromEnv()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	adminDSN := cfg.PostgresDSN
	db := fmt.Sprintf("trial_crash_%d", time.Now().UnixNano())
	if err := store.CreateDatabase(ctx, adminDSN, db); err != nil {
		t.Fatal(err)
	}
	runID := time.Now().UnixNano()
	cfg.PostgresDSN = store.WithDatabase(adminDSN, db)
	cfg.Topic = fmt.Sprintf("clinical.crash.%d", runID)
	cfg.DLQTopic = cfg.Topic + ".dlq"
	cfg.Group = fmt.Sprintf("clinical-crash-%d", runID)
	cfg.TransactionalID = fmt.Sprintf("clinical-crash-producer-%d", runID)

	rt, err := app.Bootstrap(ctx, cfg, true)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = rt.Admin.DeleteTopic(context.Background(), cfg.Topic)
		_ = rt.Admin.DeleteTopic(context.Background(), cfg.DLQTopic)
		rt.Close()
		_ = store.DropDatabase(context.Background(), adminDSN, db)
	}()
	if err := rt.Store.ResetAll(ctx); err != nil {
		t.Fatal(err)
	}

	gen := synthetic.New(1)
	opts := projector.Options{
		Brokers: cfg.Brokers, Topic: cfg.Topic, DLQTopic: cfg.DLQTopic, Group: cfg.Group,
		Store: rt.Store, SchemaRegistry: rt.SR, DLQ: rt.DLQ, Admin: rt.Admin,
		Metrics: rt.Metrics, DedupTTL: cfg.DedupTTL, LagInterval: cfg.LagInterval,
	}

	opts.StopAfter = 20
	p1, err := projector.New(opts)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- p1.Run(ctx) }()

	produceReports(t, ctx, rt.Producer, gen, 20)
	waitForEvents(t, ctx, rt.Store, 20, 30*time.Second)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	p1.Close()

	reports := produceReports(t, ctx, rt.Producer, gen, 40)
	dup, err := rt.Producer.RecordReported(reports[0], false)
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.Producer.ProduceBatch(ctx, []*kgo.Record{dup}); err != nil {
		t.Fatal(err)
	}

	opts.StopAfter = 0
	p2, err := projector.New(opts)
	if err != nil {
		t.Fatal(err)
	}
	runCtx, runCancel := context.WithCancel(ctx)
	done2 := make(chan error, 1)
	go func() { done2 <- p2.Run(runCtx) }()
	waitForEvents(t, ctx, rt.Store, 60, 30*time.Second)
	runCancel()
	if err := <-done2; err != nil {
		t.Fatal(err)
	}
	p2.Close()

	counts, err := rt.Store.Counts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if counts.EventLog != 60 || counts.ProcessedEvents != 60 {
		t.Fatalf("after crash recovery: event_log=%d dedup=%d, want 60/60", counts.EventLog, counts.ProcessedEvents)
	}
	if counts.ProjectionA == 0 {
		t.Fatal("projection is empty")
	}
}

func produceReports(t *testing.T, ctx context.Context, prod *kafka.Producer, gen *synthetic.Generator, n int) []event.Reported {
	t.Helper()
	reports := make([]event.Reported, 0, n)
	for i := 0; i < n; i++ {
		r := gen.Reported(time.Now())
		rec, err := prod.RecordReported(r, false)
		if err != nil {
			t.Fatal(err)
		}
		if err := prod.ProduceBatch(ctx, []*kgo.Record{rec}); err != nil {
			t.Fatal(err)
		}
		reports = append(reports, r)
	}
	return reports
}

func waitForEvents(t *testing.T, ctx context.Context, st *store.Store, want int64, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		counts, err := st.Counts(ctx)
		if err == nil && counts.EventLog >= want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("event_log=%d want>=%d err=%v", counts.EventLog, want, err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("context done: %v", ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}
