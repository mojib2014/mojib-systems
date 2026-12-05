package store

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/event"
)

func testStore(t *testing.T) *Store {
	t.Helper()
	if os.Getenv("LEDGER_INTEGRATION") != "1" {
		t.Skip("set LEDGER_INTEGRATION=1 to run Postgres integration tests")
	}
	dsn := os.Getenv("LEDGER_POSTGRES_DSN")
	if dsn == "" {
		dsn = "postgres://trial:trial@localhost:5432/trial?sslmode=disable"
	}
	ctx := context.Background()
	s, err := Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.ResetAll(ctx); err != nil {
		t.Fatal(err)
	}
	return s
}

func reportedItem(id, agg string, offset int64, at time.Time, severity string) Item {
	r := &event.Reported{
		Envelope: event.Envelope{
			EventID: id, EventType: event.TypeReported, SchemaVersion: 2,
			AggregateID: agg, OccurredAt: at, Actor: "system:test",
		},
		TrialID: "T1", SubjectID: "S1", Term: "Headache", Severity: severity,
		Status: "open", OnsetDate: "2026-01-02", Reporter: "site-01",
		Notes: "synthetic notes",
	}
	return Item{
		EventID: id, EventType: r.EventType, SchemaVersion: 2, AggregateID: agg,
		OccurredAt: at, Actor: r.Actor, Offset: offset, Payload: []byte(`{"eventId":"` + id + `"}`),
		Reported: r,
	}
}

func TestApplyDedupAndSwap(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	now := time.Now().UTC()

	res, err := s.ApplyBatch(ctx, []Item{reportedItem("e1", "trial/T1/subject/S1", 0, now, "mild")}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if res.Applied != 1 || res.Duplicates != 0 {
		t.Fatalf("first apply = %+v", res)
	}

	res, err = s.ApplyBatch(ctx, []Item{reportedItem("e1", "trial/T1/subject/S1", 1, now, "mild")}, 1)
	if err != nil {
		t.Fatal(err)
	}
	if res.Applied != 0 || res.Duplicates != 1 {
		t.Fatalf("duplicate apply = %+v", res)
	}

	res, err = s.ApplyBatch(ctx, []Item{reportedItem("e2", "trial/T1/subject/S1", 2, now.Add(time.Second), "severe")}, 2)
	if err != nil {
		t.Fatal(err)
	}
	if res.Applied != 1 {
		t.Fatalf("second apply = %+v", res)
	}

	m, err := s.GetAdverseEvent(ctx, "projection_a", "trial/T1/subject/S1")
	if err != nil {
		t.Fatal(err)
	}
	if m.Severity != "severe" || m.Version != 2 || m.LastEventID != "e2" {
		t.Fatalf("read model = %+v", m)
	}

	// A late, older event must not overwrite newer state.
	res, err = s.ApplyBatch(ctx, []Item{reportedItem("e0", "trial/T1/subject/S1", 1, now.Add(-time.Second), "mild")}, 1)
	if err != nil {
		t.Fatal(err)
	}
	if res.Applied != 1 {
		t.Fatalf("stale apply = %+v", res)
	}
	m, err = s.GetAdverseEvent(ctx, "projection_a", "trial/T1/subject/S1")
	if err != nil {
		t.Fatal(err)
	}
	if m.Severity != "severe" || m.Version != 2 {
		t.Fatalf("stale event overwrote read model: %+v", m)
	}

	// Severity change applies in order.
	sc := &event.SeverityChanged{
		Envelope: event.Envelope{
			EventID: "e3", EventType: event.TypeSeverityChanged, SchemaVersion: 1,
			AggregateID: "trial/T1/subject/S1", OccurredAt: now.Add(2 * time.Second), Actor: "system:test",
		},
		PreviousSeverity: "severe", NewSeverity: "life-threatening", Reason: "worsened",
	}
	_, err = s.ApplyBatch(ctx, []Item{{
		EventID: "e3", EventType: sc.EventType, SchemaVersion: 1, AggregateID: sc.AggregateID,
		OccurredAt: sc.OccurredAt, Actor: sc.Actor, Offset: 3, Payload: []byte(`{}`), SeverityChanged: sc,
	}}, 3)
	if err != nil {
		t.Fatal(err)
	}
	m, err = s.GetAdverseEvent(ctx, "projection_a", "trial/T1/subject/S1")
	if err != nil {
		t.Fatal(err)
	}
	if m.Severity != "life-threatening" || m.Version != 3 {
		t.Fatalf("severity change read model = %+v", m)
	}

	// Rebuild into the inactive schema and swap.
	if err := s.ResetProjection(ctx, "projection_b"); err != nil {
		t.Fatal(err)
	}
	items := []Item{
		reportedItem("e1", "trial/T1/subject/S1", 0, now, "mild"),
		reportedItem("e2", "trial/T1/subject/S1", 2, now.Add(time.Second), "severe"),
	}
	if _, err := s.ApplyRebuildBatch(ctx, "projection_b", items); err != nil {
		t.Fatal(err)
	}
	old, err := s.SwapProjection(ctx, "projection_b", 3)
	if err != nil {
		t.Fatal(err)
	}
	if old != "projection_a" {
		t.Fatalf("old active = %q", old)
	}
	active, err := s.ActiveSchema(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if active != "projection_b" {
		t.Fatalf("active = %q", active)
	}
	m, err = s.GetAdverseEvent(ctx, active, "trial/T1/subject/S1")
	if err != nil {
		t.Fatal(err)
	}
	if m.Severity != "severe" || m.Version != 2 {
		t.Fatalf("rebuilt read model = %+v", m)
	}

	// Swapping when behind the live offset is refused.
	if _, err := s.SwapProjection(ctx, "projection_a", 0); err != ErrNotCaughtUp {
		t.Fatalf("expected ErrNotCaughtUp, got %v", err)
	}

	c, err := s.Counts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if c.EventLog != 4 {
		t.Fatalf("event_log count = %d", c.EventLog)
	}
	if c.ProcessedEvents != 4 {
		t.Fatalf("processed count = %d", c.ProcessedEvents)
	}

	lat, err := s.ProjectionLatency(ctx, time.Now().Add(-time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if lat.Count != 4 {
		t.Fatalf("latency count = %d", lat.Count)
	}

	deleted, err := s.CleanupDedup(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	if deleted != 4 {
		t.Fatalf("dedup deleted = %d", deleted)
	}
}

func TestParseAggregateID(t *testing.T) {
	trial, subject := event.ParseAggregateID("trial/T9/subject/S42")
	if trial != "T9" || subject != "S42" {
		t.Fatalf("trial=%q subject=%q", trial, subject)
	}
	trial, subject = event.ParseAggregateID("bad")
	if trial != "" || subject != "" {
		t.Fatalf("trial=%q subject=%q", trial, subject)
	}
}
