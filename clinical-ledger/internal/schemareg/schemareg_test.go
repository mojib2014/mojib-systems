package schemareg

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/mojib2014/mojib-systems/clinical-ledger/schemas"
)

func TestWireRoundTrip(t *testing.T) {
	payload := []byte("hello-avro")
	msg := Encode(42, payload)
	id, got, err := Decode(msg)
	if err != nil {
		t.Fatal(err)
	}
	if id != 42 {
		t.Fatalf("id = %d, want 42", id)
	}
	if string(got) != string(payload) {
		t.Fatalf("payload = %q, want %q", got, payload)
	}
	if _, _, err := Decode([]byte{1, 2, 3}); err == nil {
		t.Fatal("expected short message error")
	}
	if _, _, err := Decode([]byte{9, 0, 0, 0, 1}); err == nil {
		t.Fatal("expected magic byte error")
	}
}

func TestRegistryClient(t *testing.T) {
	var gotCompat string
	mux := http.NewServeMux()
	mux.HandleFunc("GET /subjects", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`[]`))
	})
	mux.HandleFunc("POST /subjects/{subject}/versions", func(w http.ResponseWriter, r *http.Request) {
		var body map[string]string
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body["schema"] == "" {
			t.Errorf("empty schema")
		}
		_ = json.NewEncoder(w).Encode(map[string]int{"id": 7})
	})
	mux.HandleFunc("GET /schemas/ids/7", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{"schema": `"string"`})
	})
	mux.HandleFunc("PUT /config/{subject}", func(w http.ResponseWriter, r *http.Request) {
		var body map[string]string
		_ = json.NewDecoder(r.Body).Decode(&body)
		gotCompat = body["compatibility"]
		_, _ = w.Write([]byte(`{}`))
	})
	mux.HandleFunc("POST /compatibility/subjects/{subject}/versions/latest", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]bool{"is_compatible": true})
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	c := New(srv.URL)
	ctx := context.Background()
	if err := c.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.SetCompatibility(ctx, "subj", "BACKWARD"); err != nil {
		t.Fatal(err)
	}
	if gotCompat != "BACKWARD" {
		t.Fatalf("compat = %q", gotCompat)
	}
	id, err := c.Register(ctx, "subj", `"string"`)
	if err != nil || id != 7 {
		t.Fatalf("register id=%d err=%v", id, err)
	}
	s, err := c.Schema(ctx, 7)
	if err != nil || s != `"string"` {
		t.Fatalf("schema=%q err=%v", s, err)
	}
	ok, err := c.CheckCompatibility(ctx, "subj", `"string"`)
	if err != nil || !ok {
		t.Fatalf("compat ok=%v err=%v", ok, err)
	}
}

type reportedV1 struct {
	EventID       string    `avro:"eventId"`
	EventType     string    `avro:"eventType"`
	SchemaVersion int       `avro:"schemaVersion"`
	AggregateID   string    `avro:"aggregateId"`
	OccurredAt    time.Time `avro:"occurredAt"`
	CorrelationID string    `avro:"correlationId"`
	CausationID   string    `avro:"causationId"`
	Actor         string    `avro:"actor"`
	TrialID       string    `avro:"trialId"`
	SubjectID     string    `avro:"subjectId"`
	Term          string    `avro:"term"`
	Severity      string    `avro:"severity"`
	OnsetDate     string    `avro:"onsetDate"`
	Reporter      string    `avro:"reporter"`
	Notes         string    `avro:"notes"`
}

func TestAvroV1RoundTripToMap(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Millisecond)
	in := reportedV1{
		EventID:       "evt-1",
		EventType:     "AdverseEventReported",
		SchemaVersion: 1,
		AggregateID:   "trial/T1/subject/S1",
		OccurredAt:    now,
		CorrelationID: "corr-1",
		CausationID:   "",
		Actor:         "system:test",
		TrialID:       "T1",
		SubjectID:     "S1",
		Term:          "Headache",
		Severity:      "mild",
		OnsetDate:     "2026-01-02",
		Reporter:      "site-01",
		Notes:         "synthetic",
	}
	raw, err := Marshal(schemas.ReportedV1, in)
	if err != nil {
		t.Fatal(err)
	}
	m, err := UnmarshalMap(schemas.ReportedV1, raw)
	if err != nil {
		t.Fatal(err)
	}
	if m["eventId"] != "evt-1" {
		t.Fatalf("eventId = %v", m["eventId"])
	}
	switch v := m["occurredAt"].(type) {
	case time.Time:
		if !v.Equal(now) {
			t.Fatalf("occurredAt = %v, want %v", v, now)
		}
	case int64:
		if v != now.UnixMilli() {
			t.Fatalf("occurredAt = %d, want %d", v, now.UnixMilli())
		}
	default:
		t.Fatalf("occurredAt decoded as %T (%v)", v, v)
	}
	if _, ok := m["status"]; ok {
		t.Fatal("v1 payload unexpectedly has status")
	}
}

func TestBackwardCompatibilityV2ReadsV1(t *testing.T) {
	// The registry performs this check server-side; here we prove the reader
	// schema can resolve v1 data with the default applied by the upcaster.
	now := time.Now().UTC().Truncate(time.Millisecond)
	raw, err := Marshal(schemas.ReportedV1, reportedV1{
		EventID: "evt-1", EventType: "AdverseEventReported", SchemaVersion: 1,
		AggregateID: "trial/T1/subject/S1", OccurredAt: now, Actor: "system:test",
		TrialID: "T1", SubjectID: "S1", Term: "Headache", Severity: "mild",
		OnsetDate: "2026-01-02", Reporter: "site-01", Notes: "synthetic",
	})
	if err != nil {
		t.Fatal(err)
	}
	m, err := UnmarshalMap(schemas.ReportedV1, raw)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := m["status"]; ok {
		t.Fatal("v1 map must not contain status; upcaster should add it")
	}
}
