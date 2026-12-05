package event

import (
	"strings"
	"testing"
	"time"
)

func baseMap() map[string]any {
	return map[string]any{
		"eventId":       "evt-1",
		"eventType":     TypeReported,
		"schemaVersion": int32(1),
		"aggregateId":   "trial/T1/subject/S1",
		"occurredAt":    int64(1767225600000),
		"correlationId": "corr-1",
		"causationId":   "",
		"actor":         "system:test",
		"trialId":       "T1",
		"subjectId":     "S1",
		"term":          "Headache",
		"severity":      "mild",
		"onsetDate":     "2026-01-02",
		"reporter":      "site-01",
		"notes":         "synthetic",
	}
}

func TestUpcastV1DefaultsStatus(t *testing.T) {
	r, err := UpcastReported(baseMap())
	if err != nil {
		t.Fatal(err)
	}
	if r.Status != "open" {
		t.Fatalf("status = %q, want open", r.Status)
	}
	if r.SchemaVersion != 1 {
		t.Fatalf("schemaVersion = %d", r.SchemaVersion)
	}
	if r.OccurredAt.UnixMilli() != 1767225600000 {
		t.Fatalf("occurredAt = %v", r.OccurredAt)
	}
}

func TestUpcastV2KeepsStatus(t *testing.T) {
	m := baseMap()
	m["schemaVersion"] = 2
	m["status"] = "closed"
	r, err := UpcastReported(m)
	if err != nil {
		t.Fatal(err)
	}
	if r.Status != "closed" {
		t.Fatalf("status = %q, want closed", r.Status)
	}
}

func TestUpcastTimeAsTime(t *testing.T) {
	m := baseMap()
	now := time.Now().UTC().Truncate(time.Millisecond)
	m["occurredAt"] = now
	r, err := UpcastReported(m)
	if err != nil {
		t.Fatal(err)
	}
	if !r.OccurredAt.Equal(now) {
		t.Fatalf("occurredAt = %v, want %v", r.OccurredAt, now)
	}
}

func TestUpcastMissingIDFails(t *testing.T) {
	m := baseMap()
	delete(m, "eventId")
	if _, err := UpcastReported(m); err == nil {
		t.Fatal("expected missing eventId error")
	}
}

func TestValidateReported(t *testing.T) {
	r, err := UpcastReported(baseMap())
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateReported(r); err != nil {
		t.Fatalf("valid report rejected: %v", err)
	}

	bad := r
	bad.Severity = "catastrophic"
	if err := ValidateReported(bad); err == nil {
		t.Fatal("expected invalid severity error")
	}
	bad = r
	bad.OnsetDate = "02/01/2026"
	if err := ValidateReported(bad); err == nil {
		t.Fatal("expected invalid onsetDate error")
	}
	bad = r
	bad.EventType = TypeSeverityChanged
	if err := ValidateReported(bad); err == nil {
		t.Fatal("expected event type mismatch error")
	}
}

func TestValidateSeverityChanged(t *testing.T) {
	s := SeverityChanged{
		Envelope: Envelope{
			EventID: "evt-2", EventType: TypeSeverityChanged, SchemaVersion: 1,
			AggregateID: "trial/T1/subject/S1", OccurredAt: time.Now(), Actor: "system:test",
		},
		PreviousSeverity: "mild", NewSeverity: "severe", Reason: "worsened",
	}
	if err := ValidateSeverityChanged(s); err != nil {
		t.Fatalf("valid change rejected: %v", err)
	}
	s.NewSeverity = "mild"
	if err := ValidateSeverityChanged(s); err == nil {
		t.Fatal("expected same-severity error")
	}
}

func TestRedaction(t *testing.T) {
	in := "Patient Jane Doe, MRN: 998877, SSN 123-45-6789, phone 555-123-4567, email jane@example.test"
	out := RedactText(in)
	for _, leaked := range []string{"jane@example.test", "555-123-4567", "998877", "123-45-6789"} {
		if strings.Contains(out, leaked) {
			t.Fatalf("redaction leaked %q in %q", leaked, out)
		}
	}
	for _, marker := range []string{"[redacted-email]", "[redacted-phone]", "[redacted-mrn]", "[redacted-ssn]"} {
		if !strings.Contains(out, marker) {
			t.Fatalf("missing marker %q in %q", marker, out)
		}
	}
}

func TestLogSafeHasNoNotes(t *testing.T) {
	r := Reported{Envelope: Envelope{EventID: "evt-1"}, Notes: "secret"}
	for i := 0; i < len(r.LogSafe()); i += 2 {
		if r.LogSafe()[i] == "notes" {
			t.Fatal("LogSafe must not include notes")
		}
	}
}
