// Package schemareg is a small Confluent-compatible Schema Registry client and
// Avro wire-format codec. It deliberately speaks only the subset of the REST API
// this project needs, so the behaviour is easy to audit.
package schemareg

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Client talks to a Confluent-compatible Schema Registry.
type Client struct {
	baseURL string
	http    *http.Client
}

// New returns a client for baseURL, e.g. http://localhost:8081.
func New(baseURL string) *Client {
	return &Client{
		baseURL: strings.TrimRight(baseURL, "/"),
		http:    &http.Client{Timeout: 10 * time.Second},
	}
}

type apiError struct {
	Code    int    `json:"error_code"`
	Message string `json:"message"`
}

func (c *Client) do(ctx context.Context, method, path string, body any, out any) error {
	var rdr io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rdr = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, rdr)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/vnd.schemaregistry.v1+json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		var ae apiError
		if json.Unmarshal(raw, &ae) == nil && ae.Message != "" {
			return fmt.Errorf("schema registry %s %s: %d: %s", method, path, resp.StatusCode, ae.Message)
		}
		return fmt.Errorf("schema registry %s %s: %d: %s", method, path, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if out != nil {
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("decode schema registry response: %w", err)
		}
	}
	return nil
}

// WaitReady polls the registry until it answers or ctx expires.
func (c *Client) WaitReady(ctx context.Context) error {
	t := time.NewTicker(500 * time.Millisecond)
	defer t.Stop()
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/subjects", nil)
		if err == nil {
			resp, err := c.http.Do(req)
			if err == nil {
				io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
				if resp.StatusCode == http.StatusOK {
					return nil
				}
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("schema registry not ready: %w", ctx.Err())
		case <-t.C:
		}
	}
}

// SetCompatibility sets the compatibility level for a subject.
func (c *Client) SetCompatibility(ctx context.Context, subject, level string) error {
	return c.do(ctx, http.MethodPut, "/config/"+url.PathEscape(subject), map[string]string{"compatibility": level}, nil)
}

// Register registers schema under subject and returns its global id.
func (c *Client) Register(ctx context.Context, subject, schema string) (int, error) {
	var out struct {
		ID int `json:"id"`
	}
	err := c.do(ctx, http.MethodPost, "/subjects/"+url.PathEscape(subject)+"/versions", map[string]string{"schema": schema}, &out)
	return out.ID, err
}

// Schema returns the canonical schema text for a global id.
func (c *Client) Schema(ctx context.Context, id int) (string, error) {
	var out struct {
		Schema string `json:"schema"`
	}
	err := c.do(ctx, http.MethodGet, fmt.Sprintf("/schemas/ids/%d", id), nil, &out)
	return out.Schema, err
}

// CheckCompatibility asks the registry whether schema can read the latest version.
func (c *Client) CheckCompatibility(ctx context.Context, subject, schema string) (bool, error) {
	var out struct {
		Compatible bool `json:"is_compatible"`
	}
	err := c.do(ctx, http.MethodPost, "/compatibility/subjects/"+url.PathEscape(subject)+"/versions/latest", map[string]string{"schema": schema}, &out)
	return out.Compatible, err
}

// ErrNotFound is returned when a schema id does not exist.
var ErrNotFound = errors.New("schema not found")
