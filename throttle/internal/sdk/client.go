// Package sdk is a small HTTP client for the Throttle service.
package sdk

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// Client calls the Throttle JSON API.
type Client struct {
	BaseURL string
	HTTP    *http.Client
}

// New constructs a client with a 5s timeout.
func New(baseURL string) *Client {
	return &Client{
		BaseURL: strings.TrimRight(baseURL, "/"),
		HTTP:    &http.Client{Timeout: 5 * time.Second},
	}
}

// CheckRequest is an admission request.
type CheckRequest struct {
	Key       string `json:"key"`
	Limit     int64  `json:"limit"`
	WindowMS  int64  `json:"window_ms"`
	Algorithm string `json:"algorithm,omitempty"`
	Cost      int64  `json:"cost,omitempty"`
}

// CheckResponse is an admission decision.
type CheckResponse struct {
	Allowed      bool   `json:"allowed"`
	Remaining    int64  `json:"remaining"`
	ResetAfterMS int64  `json:"reset_after_ms"`
	Algorithm    string `json:"algorithm"`
	Degraded     bool   `json:"degraded"`
}

// Check asks the service whether one unit may proceed.
func (c *Client) Check(ctx context.Context, req CheckRequest) (CheckResponse, error) {
	var out CheckResponse
	err := c.post(ctx, "/v1/check", req, &out)
	return out, err
}

// LockResponse is the result of an acquire or release.
type LockResponse struct {
	OK    bool   `json:"ok"`
	Kind  string `json:"kind"`
	Token int64  `json:"token,omitempty"`
	Value string `json:"value,omitempty"`
}

// AcquireLease takes a fencing lease and returns its token.
func (c *Client) AcquireLease(ctx context.Context, name string, ttl time.Duration) (LockResponse, error) {
	var out LockResponse
	err := c.post(ctx, "/v1/lock/acquire", map[string]any{
		"name":   name,
		"ttl_ms": ttl.Milliseconds(),
		"kind":   "lease",
	}, &out)
	return out, err
}

// ReleaseLease releases a fencing lease by token.
func (c *Client) ReleaseLease(ctx context.Context, name string, token int64) (LockResponse, error) {
	var out LockResponse
	err := c.post(ctx, "/v1/lock/release", map[string]any{
		"name":  name,
		"token": token,
		"kind":  "lease",
	}, &out)
	return out, err
}

// AcquireRedlock takes a Redlock and returns its value.
func (c *Client) AcquireRedlock(ctx context.Context, name string, ttl time.Duration) (LockResponse, error) {
	var out LockResponse
	err := c.post(ctx, "/v1/lock/acquire", map[string]any{
		"name":   name,
		"ttl_ms": ttl.Milliseconds(),
		"kind":   "redlock",
	}, &out)
	return out, err
}

// FencedWrite writes behind the fencing guard.
func (c *Client) FencedWrite(ctx context.Context, name string, token int64, state string) (bool, error) {
	var out struct {
		Accepted bool `json:"accepted"`
	}
	err := c.post(ctx, "/v1/lock/write", map[string]any{
		"name":  name,
		"token": token,
		"state": state,
	}, &out)
	return out.Accepted, err
}

func (c *Client) post(ctx context.Context, path string, in, out any) error {
	body, err := json.Marshal(in)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	payload, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode >= 300 {
		return fmt.Errorf("throttle: status %d: %s", resp.StatusCode, strings.TrimSpace(string(payload)))
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(payload, out)
}
