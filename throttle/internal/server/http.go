package server

import (
	"context"
	"encoding/json"
	"net/http"
	"time"
)

type checkRequest struct {
	Key       string `json:"key"`
	Limit     int64  `json:"limit"`
	WindowMS  int64  `json:"window_ms"`
	Algorithm string `json:"algorithm"`
	Cost      int64  `json:"cost"`
}

type checkResponse struct {
	Allowed      bool   `json:"allowed"`
	Remaining    int64  `json:"remaining"`
	ResetAfterMS int64  `json:"reset_after_ms"`
	Algorithm    string `json:"algorithm"`
	Degraded     bool   `json:"degraded"`
}

type lockRequest struct {
	Name  string `json:"name"`
	TTLMS int64  `json:"ttl_ms"`
	Kind  string `json:"kind"`
	Token int64  `json:"token"`
	Value string `json:"value"`
}

type lockResponse struct {
	OK    bool   `json:"ok"`
	Kind  string `json:"kind"`
	Token int64  `json:"token,omitempty"`
	Value string `json:"value,omitempty"`
}

type writeRequest struct {
	Name  string `json:"name"`
	Token int64  `json:"token"`
	State string `json:"state"`
}

type writeResponse struct {
	Accepted bool `json:"accepted"`
}

type stateResponse struct {
	State string `json:"state"`
	Token int64  `json:"token"`
}

type errorResponse struct {
	Error string `json:"error"`
}

// NewHTTPHandler wires the JSON API.
func NewHTTPHandler(svc *Service) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := requestContext(r)
		defer cancel()
		ok, detail := svc.Health(ctx)
		status := http.StatusOK
		if !ok {
			status = http.StatusServiceUnavailable
		}
		writeJSON(w, status, map[string]any{"ok": ok, "redis": detail, "fail_mode": failModeName(svc)})
	})

	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		svc.Metrics().WritePrometheus(w)
	})

	mux.HandleFunc("POST /v1/check", func(w http.ResponseWriter, r *http.Request) {
		var req checkRequest
		if !decode(w, r, &req) {
			return
		}
		ctx, cancel := requestContext(r)
		defer cancel()
		out, err := svc.Check(ctx, CheckInput{
			Key:       req.Key,
			Limit:     req.Limit,
			WindowMS:  req.WindowMS,
			Algorithm: req.Algorithm,
			Cost:      req.Cost,
		})
		if err != nil {
			writeError(w, http.StatusBadRequest, err)
			return
		}
		writeJSON(w, http.StatusOK, checkResponse{
			Allowed:      out.Allowed,
			Remaining:    out.Remaining,
			ResetAfterMS: out.ResetAfterMS,
			Algorithm:    out.Algorithm,
			Degraded:     out.Degraded,
		})
	})

	mux.HandleFunc("POST /v1/lock/acquire", func(w http.ResponseWriter, r *http.Request) {
		var req lockRequest
		if !decode(w, r, &req) {
			return
		}
		ctx, cancel := requestContext(r)
		defer cancel()
		out, err := svc.AcquireLock(ctx, LockInput{Name: req.Name, TTLMS: req.TTLMS, Kind: req.Kind})
		if err != nil {
			writeError(w, http.StatusBadRequest, err)
			return
		}
		writeJSON(w, http.StatusOK, lockResponse{OK: out.OK, Kind: out.Kind, Token: out.Token, Value: out.Value})
	})

	mux.HandleFunc("POST /v1/lock/release", func(w http.ResponseWriter, r *http.Request) {
		var req lockRequest
		if !decode(w, r, &req) {
			return
		}
		ctx, cancel := requestContext(r)
		defer cancel()
		out, err := svc.ReleaseLock(ctx, LockInput{Name: req.Name, Kind: req.Kind, Token: req.Token, Value: req.Value})
		if err != nil {
			writeError(w, http.StatusBadRequest, err)
			return
		}
		writeJSON(w, http.StatusOK, lockResponse{OK: out.OK, Kind: out.Kind})
	})

	mux.HandleFunc("POST /v1/lock/write", func(w http.ResponseWriter, r *http.Request) {
		var req writeRequest
		if !decode(w, r, &req) {
			return
		}
		ctx, cancel := requestContext(r)
		defer cancel()
		accepted, err := svc.FencedWrite(ctx, req.Name, req.Token, req.State)
		if err != nil {
			writeError(w, http.StatusInternalServerError, err)
			return
		}
		writeJSON(w, http.StatusOK, writeResponse{Accepted: accepted})
	})

	mux.HandleFunc("GET /v1/lock/state", func(w http.ResponseWriter, r *http.Request) {
		name := r.URL.Query().Get("name")
		if name == "" {
			writeError(w, http.StatusBadRequest, errString("name is required"))
			return
		}
		ctx, cancel := requestContext(r)
		defer cancel()
		state, token, err := svc.LockState(ctx, name)
		if err != nil {
			writeError(w, http.StatusInternalServerError, err)
			return
		}
		writeJSON(w, http.StatusOK, stateResponse{State: state, Token: token})
	})

	mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"service": "throttle",
			"endpoints": []string{
				"POST /v1/check",
				"POST /v1/lock/acquire",
				"POST /v1/lock/release",
				"POST /v1/lock/write",
				"GET /v1/lock/state?name=",
				"GET /healthz",
				"GET /metrics",
			},
		})
	})

	return mux
}

func failModeName(svc *Service) string {
	if svc.failOpen {
		return "open"
	}
	return "closed"
}

func requestContext(r *http.Request) (context.Context, context.CancelFunc) {
	return context.WithTimeout(r.Context(), 2*time.Second)
}

func decode(w http.ResponseWriter, r *http.Request, dst any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, errorResponse{Error: err.Error()})
}

type errString string

func (e errString) Error() string { return string(e) }
