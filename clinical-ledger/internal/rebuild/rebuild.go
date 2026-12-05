// Package rebuild implements the blue-green read-model rebuild. It replays the
// committed log from offset 0 into the inactive schema, catches up to the live
// projection watermark, then swaps the active pointer under the projection lock.
package rebuild

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/codec"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/metrics"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/schemareg"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/store"
)

// Options configures a rebuild.
type Options struct {
	Brokers        []string
	Topic          string
	Store          *store.Store
	SchemaRegistry *schemareg.Client
	Metrics        *metrics.Metrics
	Batch          int
	Timeout        time.Duration
}

// Result summarises a completed rebuild.
type Result struct {
	FromSchema  string        `json:"fromSchema"`
	ToSchema    string        `json:"toSchema"`
	Events      int64         `json:"events"`
	Duration    time.Duration `json:"duration"`
	FinalOffset int64         `json:"finalOffset"`
	SwappedAt   time.Time     `json:"swappedAt"`
}

// Rebuilder owns one rebuild run.
type Rebuilder struct {
	brokers []string
	topic   string
	store   *store.Store
	metrics *metrics.Metrics
	batch   int
	timeout time.Duration
	dec     *codec.Decoder
}

// New builds a rebuilder.
func New(opts Options) *Rebuilder {
	batch := opts.Batch
	if batch <= 0 {
		batch = 500
	}
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = 10 * time.Minute
	}
	return &Rebuilder{
		brokers: opts.Brokers, topic: opts.Topic, store: opts.Store,
		metrics: opts.Metrics, batch: batch, timeout: timeout,
		dec: codec.New(opts.SchemaRegistry),
	}
}

// Run performs the rebuild and returns when the pointer has been swapped.
func (r *Rebuilder) Run(ctx context.Context) (Result, error) {
	ctx, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()

	start := time.Now()
	st, err := r.store.ProjectionState(ctx)
	if err != nil {
		return Result{}, err
	}
	target := "projection_b"
	if st.ActiveSchema == "projection_b" {
		target = "projection_a"
	}

	r.metrics.RebuildInProgress.Set(1)
	defer r.metrics.RebuildInProgress.Set(0)
	if err := r.store.ResetProjection(ctx, target); err != nil {
		return Result{}, fmt.Errorf("reset %s: %w", target, err)
	}
	slog.Info("rebuild started", "from", st.ActiveSchema, "to", target)

	client, err := kgo.NewClient(
		kgo.SeedBrokers(r.brokers...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			r.topic: {0: kgo.NewOffset().AtStart()},
		}),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
	)
	if err != nil {
		return Result{}, err
	}
	defer client.Close()

	var events int64
	appliedOffset := int64(-1)
	var lastRecordAt time.Time
	for {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil {
			return Result{}, ctx.Err()
		}

		var items []store.Item
		fetches.EachRecord(func(rec *kgo.Record) {
			lastRecordAt = time.Now()
			if rec.Offset > appliedOffset {
				appliedOffset = rec.Offset
			}
			it, err := r.dec.Decode(ctx, rec)
			if err != nil {
				slog.Debug("rebuild skipped invalid record", "partition", rec.Partition, "offset", rec.Offset, "err", err)
				return
			}
			items = append(items, it)
		})
		for len(items) > 0 {
			n := len(items)
			if n > r.batch {
				n = r.batch
			}
			applied, err := r.store.ApplyRebuildBatch(ctx, target, items[:n])
			if err != nil {
				return Result{}, fmt.Errorf("apply rebuild batch: %w", err)
			}
			events += int64(applied)
			r.metrics.RebuildEvents.Set(float64(events))
			items = items[n:]
		}

		live, err := r.store.ProjectionState(ctx)
		if err != nil {
			return Result{}, err
		}
		// The Kafka high watermark can include transaction control markers that
		// read_committed consumers never receive. Use the live data watermark
		// plus a short quiet period to decide that the rebuild has caught up.
		quiet := time.Since(start) >= 500*time.Millisecond
		if !lastRecordAt.IsZero() {
			quiet = time.Since(lastRecordAt) >= 250*time.Millisecond
		}
		if appliedOffset >= live.LastOffset && quiet {
			old, err := r.store.SwapProjection(ctx, target, appliedOffset)
			if errors.Is(err, store.ErrNotCaughtUp) {
				continue
			}
			if err != nil {
				return Result{}, fmt.Errorf("swap projection: %w", err)
			}
			res := Result{
				FromSchema: old, ToSchema: target, Events: events,
				Duration: time.Since(start), FinalOffset: appliedOffset, SwappedAt: time.Now(),
			}
			r.metrics.RebuildDuration.Set(res.Duration.Seconds())
			slog.Info("rebuild swapped", "from", old, "to", target, "events", events, "duration", res.Duration)
			return res, nil
		}
		if fetches.Empty() {
			select {
			case <-ctx.Done():
				return Result{}, ctx.Err()
			case <-time.After(50 * time.Millisecond):
			}
		}
	}
}
