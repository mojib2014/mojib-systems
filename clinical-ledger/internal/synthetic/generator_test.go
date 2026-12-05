package synthetic

import (
	"testing"
	"time"
)

func TestGeneratorDeterministic(t *testing.T) {
	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	a := New(7).Reported(now)
	b := New(7).Reported(now)
	if a.EventID != b.EventID || a.CorrelationID != b.CorrelationID || a.Notes != b.Notes || a.Severity != b.Severity {
		t.Fatalf("same seed produced different events:\n%+v\n%+v", a, b)
	}
	c := New(8).Reported(now)
	if a.EventID == c.EventID {
		t.Fatal("different seeds produced the same event id")
	}
}
