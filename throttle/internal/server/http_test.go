package server

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

func requireIntegration(t *testing.T) {
	t.Helper()
	if os.Getenv("THROTTLE_INTEGRATION") != "1" {
		t.Skip("set THROTTLE_INTEGRATION=1 to run Redis integration tests")
	}
}

func newTestService(t *testing.T, failMode string) *Service {
	t.Helper()
	addr := os.Getenv("THROTTLE_REDIS_ADDR")
	if addr == "" {
		addr = "127.0.0.1:6379"
	}
	svc, err := NewService(Config{
		RedisAddr:        addr,
		DefaultAlgorithm: "sliding_window_counter",
		FailMode:         failMode,
		LeaseRedisAddr:   addr,
		RedlockAddrs:     []string{"127.0.0.1:6381", "127.0.0.1:6382", "127.0.0.1:6383"},
	})
	if err != nil {
		t.Fatalf("new service: %v", err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	return svc
}

func postJSON(t *testing.T, ts *httptest.Server, path string, in any, out any) int {
	t.Helper()
	body, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	resp, err := http.Post(ts.URL+path, "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("post %s: %v", path, err)
	}
	defer resp.Body.Close()
	if out != nil {
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
			t.Fatalf("decode %s: %v", path, err)
		}
	}
	return resp.StatusCode
}

func TestHTTPCheckAndLockFlow(t *testing.T) {
	requireIntegration(t)
	svc := newTestService(t, "open")
	ts := httptest.NewServer(NewHTTPHandler(svc))
	defer ts.Close()

	key := "http-test-" + time.Now().Format("150405.000000000")

	for i := 0; i < 2; i++ {
		var out checkResponse
		status := postJSON(t, ts, "/v1/check", checkRequest{Key: key, Limit: 2, WindowMS: 10000}, &out)
		if status != http.StatusOK || !out.Allowed {
			t.Fatalf("request %d: status=%d out=%+v", i, status, out)
		}
	}
	var denied checkResponse
	if status := postJSON(t, ts, "/v1/check", checkRequest{Key: key, Limit: 2, WindowMS: 10000}, &denied); status != http.StatusOK || denied.Allowed {
		t.Fatalf("third request should be denied: status=%d out=%+v", status, denied)
	}

	name := "http-lock-" + time.Now().Format("150405.000000000")
	var acquired lockResponse
	if status := postJSON(t, ts, "/v1/lock/acquire", lockRequest{Name: name, TTLMS: 5000, Kind: "lease"}, &acquired); status != http.StatusOK || !acquired.OK || acquired.Token == 0 {
		t.Fatalf("acquire: status=%d out=%+v", status, acquired)
	}

	var fresh writeResponse
	if status := postJSON(t, ts, "/v1/lock/write", writeRequest{Name: name, Token: acquired.Token, State: "running"}, &fresh); status != http.StatusOK || !fresh.Accepted {
		t.Fatalf("fresh write: status=%d out=%+v", status, fresh)
	}
	var stale writeResponse
	if status := postJSON(t, ts, "/v1/lock/write", writeRequest{Name: name, Token: acquired.Token - 1, State: "stale"}, &stale); status != http.StatusOK || stale.Accepted {
		t.Fatalf("stale write must be rejected: status=%d out=%+v", status, stale)
	}

	resp, err := http.Get(ts.URL + "/healthz")
	if err != nil {
		t.Fatalf("healthz: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("healthz status %d", resp.StatusCode)
	}

	resp2, err := http.Get(ts.URL + "/metrics")
	if err != nil {
		t.Fatalf("metrics: %v", err)
	}
	defer resp2.Body.Close()
	body, err := io.ReadAll(resp2.Body)
	if err != nil {
		t.Fatalf("metrics read: %v", err)
	}
	if !strings.Contains(string(body), "throttle_requests_total") {
		t.Fatalf("metrics missing counter: %s", string(body))
	}
}

func TestFailOpenAndFailClosed(t *testing.T) {
	for _, tc := range []struct {
		mode    string
		allowed bool
	}{
		{"open", true},
		{"closed", false},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			svc, err := NewService(Config{
				RedisAddr:        "127.0.0.1:1",
				DefaultAlgorithm: "sliding_window_counter",
				FailMode:         tc.mode,
				LeaseRedisAddr:   "127.0.0.1:1",
			})
			if err != nil {
				t.Fatalf("new service: %v", err)
			}
			defer svc.Close()

			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()
			out, err := svc.Check(ctx, CheckInput{Key: "fail", Limit: 10, WindowMS: 1000})
			if err != nil {
				t.Fatalf("check: %v", err)
			}
			if !out.Degraded {
				t.Fatal("expected degraded=true")
			}
			if out.Allowed != tc.allowed {
				t.Fatalf("allowed=%v, want %v", out.Allowed, tc.allowed)
			}
		})
	}
}
