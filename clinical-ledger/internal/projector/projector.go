// Package projector consumes the committed event log and maintains the
// blue-green read models with consumer-side dedup.
package projector

import (
	"context"
	"log/slog"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/codec"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/kafka"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/metrics"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/schemareg"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/store"
)

// Options configures a Projector.
type Options struct {
	Brokers        []string
	Topic          string
	DLQTopic       string
	Group          string
	Store          *store.Store
	SchemaRegistry *schemareg.Client
	DLQ            *kafka.RawProducer
	Admin          *kafka.Admin
	Metrics        *metrics.Metrics
	DedupTTL       time.Duration
	LagInterval    time.Duration
	StopAfter      int // tests only: stop after this many valid events
}

// Projector is the live consumer.
type Projector struct {
	client   *kgo.Client
	store    *store.Store
	sr       *schemareg.Client
	dlq      *kafka.RawProducer
	admin    *kafka.Admin
	metrics  *metrics.Metrics
	topic    string
	dlqTopic string

	dedupTTL    time.Duration
	lagInterval time.Duration
	stopAfter   int
	applied     int
	dec         *codec.Decoder
}

// New builds a projector with a ReadCommitted consumer group.
func New(opts Options) (*Projector, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(opts.Brokers...),
		kgo.ConsumerGroup(opts.Group),
		kgo.ConsumeTopics(opts.Topic),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.DisableAutoCommit(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		return nil, err
	}
	return &Projector{
		client:      client,
		store:       opts.Store,
		sr:          opts.SchemaRegistry,
		dlq:         opts.DLQ,
		admin:       opts.Admin,
		metrics:     opts.Metrics,
		topic:       opts.Topic,
		dlqTopic:    opts.DLQTopic,
		dedupTTL:    opts.DedupTTL,
		lagInterval: opts.LagInterval,
		stopAfter:   opts.StopAfter,
		dec:         codec.New(opts.SchemaRegistry),
	}, nil
}

// Run polls until the context is cancelled.
func (p *Projector) Run(ctx context.Context) error {
	go p.trackLag(ctx)
	go p.cleanupDedup(ctx)

	for {
		fetches := p.client.PollFetches(ctx)
		if ctx.Err() != nil {
			return nil
		}
		for _, fe := range fetches.Errors() {
			slog.Warn("kafka fetch error", "topic", fe.Topic, "partition", fe.Partition, "err", fe.Err)
		}

		var records []*kgo.Record
		var items []store.Item
		var dlqRecords []*kgo.Record
		lastOffset := int64(-1)

		fetches.EachRecord(func(rec *kgo.Record) {
			records = append(records, rec)
			if rec.Offset > lastOffset {
				lastOffset = rec.Offset
			}
			it, err := p.dec.Decode(ctx, rec)
			if err != nil {
				p.metrics.Invalid.Inc()
				dlqRecords = append(dlqRecords, dlqRecord(p.dlqTopic, rec, err))
				slog.Warn("event rejected to dlq", "partition", rec.Partition, "offset", rec.Offset, "err", err)
				return
			}
			items = append(items, it)
		})

		if len(dlqRecords) > 0 {
			if err := p.retry(ctx, func() error { return p.dlq.Produce(ctx, dlqRecords...) }); err != nil {
				return err
			}
			p.metrics.DLQ.Add(float64(len(dlqRecords)))
		}

		if lastOffset >= 0 {
			var res store.ApplyResult
			if err := p.retry(ctx, func() error {
				var e error
				res, e = p.store.ApplyBatch(ctx, items, lastOffset)
				return e
			}); err != nil {
				return err
			}
			p.metrics.Projected.Add(float64(res.Applied))
			p.metrics.Duplicates.Add(float64(res.Duplicates))
			for _, it := range items {
				p.metrics.E2E.Observe(time.Since(it.OccurredAt).Seconds())
			}
		}

		if len(records) > 0 {
			if err := p.retry(ctx, func() error { return p.client.CommitRecords(ctx, records...) }); err != nil {
				return err
			}
		}

		if p.stopAfter > 0 {
			p.applied += len(items)
			if p.applied >= p.stopAfter {
				return nil
			}
		}
	}
}

// Close closes the consumer client.
func (p *Projector) Close() { p.client.Close() }

func (p *Projector) retry(ctx context.Context, fn func() error) error {
	backoff := 100 * time.Millisecond
	for {
		if err := fn(); err == nil {
			return nil
		} else {
			slog.Warn("projector retry", "err", err, "backoff", backoff)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		if backoff < 5*time.Second {
			backoff *= 2
		}
	}
}

func (p *Projector) trackLag(ctx context.Context) {
	t := time.NewTicker(p.lagInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			st, err := p.store.ProjectionState(ctx)
			if err != nil {
				continue
			}
			if st.LastEventAt != nil {
				lag := time.Since(*st.LastEventAt).Seconds()
				if lag < 0 {
					lag = 0
				}
				p.metrics.ProjectionLag.Set(lag)
			}
			if p.admin != nil {
				if end, err := p.admin.EndOffset(ctx, p.topic); err == nil {
					offsetLag := end - (st.LastOffset + 1)
					if offsetLag < 0 {
						offsetLag = 0
					}
					p.metrics.OffsetLag.Set(float64(offsetLag))
				}
			}
		}
	}
}

func (p *Projector) cleanupDedup(ctx context.Context) {
	t := time.NewTicker(5 * time.Minute)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			n, err := p.store.CleanupDedup(ctx, p.dedupTTL)
			if err != nil {
				slog.Warn("dedup cleanup failed", "err", err)
			} else if n > 0 {
				slog.Info("dedup cleanup", "deleted", n)
			}
		}
	}
}

func dlqRecord(topic string, rec *kgo.Record, cause error) *kgo.Record {
	return &kgo.Record{
		Topic:     topic,
		Key:       rec.Key,
		Value:     rec.Value,
		Timestamp: time.Now(),
		Headers: []kgo.RecordHeader{
			{Key: "error", Value: []byte(cause.Error())},
			{Key: "original-topic", Value: []byte(rec.Topic)},
			{Key: "original-partition", Value: []byte(strconv.Itoa(int(rec.Partition)))},
			{Key: "original-offset", Value: []byte(strconv.FormatInt(rec.Offset, 10))},
			{Key: "failed-at", Value: []byte(time.Now().UTC().Format(time.RFC3339))},
		},
	}
}
