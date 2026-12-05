package bench

import (
	"strings"
	"testing"
	"time"

	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/rebuild"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/store"
)

func TestRenderMarkdown(t *testing.T) {
	res := Result{
		StartedAt:            time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC),
		Database:             "trial_bench",
		Topic:                "clinical.bench.events.1",
		TargetRate:           10000,
		TargetReports:        10000,
		ConfiguredDuration:   time.Minute,
		ProduceDuration:      60 * time.Second,
		ProducedReports:      10000,
		ProducedRecords:      10600,
		DuplicateRecords:     100,
		SuppressedDuplicates: 100,
		V1Reports:            1000,
		SeverityChanges:      500,
		ExpectedEvents:       10500,
		IngestRecordsPerSec:  176.6,
		ReportsPerMin:        10000,
		Counts:               store.Counts{EventLog: 10500, ProcessedEvents: 10500, ProjectionA: 9000, ProjectionB: 9000},
		Latency:              store.LatencyStats{Count: 10500, P50: 3.1, P95: 9.2, P99: 18.4, Max: 42},
		Rebuild: rebuild.Result{
			Duration: 1200 * time.Millisecond, Events: 10600,
			FromSchema: "projection_a", ToSchema: "projection_b", FinalOffset: 10599,
		},
		RebuildReads:         120,
		ProjectionConsistent: true,
		ActiveSchemaAfter:    "projection_b",
	}
	md := renderMarkdown(res)
	for _, want := range []string{"Benchmark Results", "10000", "p50", "Rebuild", "HIPAA", "projection_b"} {
		if !strings.Contains(md, want) {
			t.Fatalf("markdown missing %q:\n%s", want, md)
		}
	}
}
