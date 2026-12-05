package server

import (
	"fmt"
	"io"
	"sync/atomic"
)

// Metrics holds process-local counters exposed at /metrics.
type Metrics struct {
	Requests   atomic.Int64
	Allowed    atomic.Int64
	Denied     atomic.Int64
	Errors     atomic.Int64
	FailOpen   atomic.Int64
	FailClosed atomic.Int64
	LocksHeld  atomic.Int64
}

// WritePrometheus renders the counters in Prometheus text format.
func (m *Metrics) WritePrometheus(w io.Writer) {
	fmt.Fprintf(w, "# HELP throttle_requests_total Admission attempts.\n")
	fmt.Fprintf(w, "# TYPE throttle_requests_total counter\n")
	fmt.Fprintf(w, "throttle_requests_total %d\n", m.Requests.Load())
	fmt.Fprintf(w, "# TYPE throttle_allowed_total counter\n")
	fmt.Fprintf(w, "throttle_allowed_total %d\n", m.Allowed.Load())
	fmt.Fprintf(w, "# TYPE throttle_denied_total counter\n")
	fmt.Fprintf(w, "throttle_denied_total %d\n", m.Denied.Load())
	fmt.Fprintf(w, "# TYPE throttle_errors_total counter\n")
	fmt.Fprintf(w, "throttle_errors_total %d\n", m.Errors.Load())
	fmt.Fprintf(w, "# TYPE throttle_fail_open_total counter\n")
	fmt.Fprintf(w, "throttle_fail_open_total %d\n", m.FailOpen.Load())
	fmt.Fprintf(w, "# TYPE throttle_fail_closed_total counter\n")
	fmt.Fprintf(w, "throttle_fail_closed_total %d\n", m.FailClosed.Load())
	fmt.Fprintf(w, "# TYPE throttle_locks_held gauge\n")
	fmt.Fprintf(w, "throttle_locks_held %d\n", m.LocksHeld.Load())
}
