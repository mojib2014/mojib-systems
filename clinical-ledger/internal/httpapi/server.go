// Package httpapi exposes the ledger's read API, health checks, metrics and an
// optional admission-controlled ingestion endpoint.
package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/event"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/kafka"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/metrics"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/store"
)

// Options configures the HTTP API.
type Options struct {
	Store            *store.Store
	Metrics          *metrics.Metrics
	Admin            *kafka.Admin
	Producer         *kafka.Producer
	Topic            string
	Group            string
	ThrottleURL      string
	ThrottleLimit    int64
	ThrottleWindowMS int64
	ThrottleFailOpen bool
}

// Server holds API dependencies.
type Server struct {
	store    *store.Store
	metrics  *metrics.Metrics
	admin    *kafka.Admin
	producer *kafka.Producer
	topic    string
	group    string
	throttle *throttleClient
}

// New builds the API server.
func New(opts Options) *Server {
	s := &Server{
		store: opts.Store, metrics: opts.Metrics, admin: opts.Admin,
		producer: opts.Producer, topic: opts.Topic, group: opts.Group,
	}
	if opts.ThrottleURL != "" {
		s.throttle = &throttleClient{
			url: opts.ThrottleURL, limit: opts.ThrottleLimit,
			windowMS: opts.ThrottleWindowMS, failOpen: opts.ThrottleFailOpen,
			http: &http.Client{Timeout: 500 * time.Millisecond},
		}
	}
	return s
}

// Handler wires the routes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.health)
	mux.HandleFunc("GET /readyz", s.ready)
	mux.Handle("GET /metrics", s.metrics.Handler())
	mux.HandleFunc("GET /v1/adverse-events", s.listEvents)
	mux.HandleFunc("GET /v1/adverse-events/{aggregateId...}", s.getEvent)
	mux.HandleFunc("GET /v1/events/{eventId}", s.getAuditEvent)
	mux.HandleFunc("GET /v1/projection", s.projection)
	mux.HandleFunc("POST /v1/events", s.ingest)
	return mux
}

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.store.Ping(ctx); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"ok": false, "postgres": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.store.Ping(ctx); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"ok": false, "postgres": err.Error()})
		return
	}
	if s.admin != nil {
		if _, err := s.admin.EndOffset(ctx, s.topic); err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"ok": false, "kafka": err.Error()})
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) listEvents(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	active, err := s.store.ActiveSchema(ctx)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	limit := 50
	if v := r.URL.Query().Get("limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			limit = n
		}
	}
	items, err := s.store.ListAdverseEvents(ctx, active, limit)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"activeSchema": active, "count": len(items), "items": items,
	})
}

func (s *Server) getEvent(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	aggregateID := r.PathValue("aggregateId")
	if aggregateID == "" {
		writeError(w, http.StatusBadRequest, "aggregateId is required")
		return
	}
	active, err := s.store.ActiveSchema(ctx)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	item, err := s.store.GetAdverseEvent(ctx, active, aggregateID)
	if errors.Is(err, pgx.ErrNoRows) {
		writeError(w, http.StatusNotFound, "aggregate not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, item)
}

func (s *Server) getAuditEvent(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	eventID := r.PathValue("eventId")
	item, err := s.store.GetEventLog(ctx, eventID)
	if errors.Is(err, pgx.ErrNoRows) {
		writeError(w, http.StatusNotFound, "event not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, item)
}

func (s *Server) projection(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	st, err := s.store.ProjectionState(ctx)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	counts, err := s.store.Counts(ctx)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	lag := 0.0
	if st.LastEventAt != nil {
		lag = time.Since(*st.LastEventAt).Seconds()
		if lag < 0 {
			lag = 0
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"activeSchema": st.ActiveSchema, "lastOffset": st.LastOffset,
		"lastEventAt": st.LastEventAt, "projectionLagSeconds": lag, "counts": counts,
	})
}

func (s *Server) ingest(w http.ResponseWriter, r *http.Request) {
	if s.producer == nil {
		writeError(w, http.StatusServiceUnavailable, "ingestion is disabled")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	var ev event.Reported
	if err := json.NewDecoder(r.Body).Decode(&ev); err != nil {
		writeError(w, http.StatusBadRequest, "invalid json: "+err.Error())
		return
	}
	if ev.EventID == "" {
		ev.EventID = uuid.NewString()
	}
	if ev.OccurredAt.IsZero() {
		ev.OccurredAt = time.Now().UTC()
	}
	if ev.SchemaVersion == 0 {
		ev.SchemaVersion = 2
	}
	if ev.EventType == "" {
		ev.EventType = event.TypeReported
	}
	if ev.Actor == "" {
		ev.Actor = "api:ingest"
	}
	if ev.Status == "" {
		ev.Status = "open"
	}
	if ev.AggregateID == "" && ev.TrialID != "" && ev.SubjectID != "" {
		ev.AggregateID = fmt.Sprintf("trial/%s/subject/%s", ev.TrialID, ev.SubjectID)
	}
	if err := event.ValidateReported(ev); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if s.throttle != nil {
		allowed, degraded, err := s.throttle.allow(r.Context(), ev.AggregateID)
		if err != nil && !s.throttle.failOpen {
			writeError(w, http.StatusServiceUnavailable, "admission control unavailable")
			return
		}
		if !allowed {
			w.Header().Set("Retry-After", "1")
			writeError(w, http.StatusTooManyRequests, "rate limited")
			return
		}
		if degraded {
			w.Header().Set("X-Throttle-Degraded", "true")
		}
	}
	rec, err := s.producer.RecordReported(ev, false)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if err := s.producer.ProduceBatch(r.Context(), []*kgo.Record{rec}); err != nil {
		writeError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{
		"accepted": true, "eventId": ev.EventID, "aggregateId": ev.AggregateID,
	})
}

type throttleClient struct {
	url      string
	limit    int64
	windowMS int64
	failOpen bool
	http     *http.Client
}

func (t *throttleClient) allow(ctx context.Context, key string) (allowed, degraded bool, err error) {
	body, _ := json.Marshal(map[string]any{
		"key": key, "limit": t.limit, "window_ms": t.windowMS,
		"algorithm": "sliding_counter", "cost": 1,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.url+"/v1/check", bytes.NewReader(body))
	if err != nil {
		return t.failOpen, true, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := t.http.Do(req)
	if err != nil {
		return t.failOpen, true, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		if t.failOpen {
			return true, true, nil
		}
		return false, true, fmt.Errorf("throttle status %d", resp.StatusCode)
	}
	var out struct {
		Allowed  bool `json:"allowed"`
		Degraded bool `json:"degraded"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return t.failOpen, true, err
	}
	return out.Allowed, out.Degraded, nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]any{"error": msg})
}
