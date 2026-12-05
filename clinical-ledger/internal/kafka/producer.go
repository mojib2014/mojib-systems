// Package kafka wraps the franz-go clients used by the ledger.
package kafka

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/event"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/schemareg"
	"github.com/mojib2014/mojib-systems/clinical-ledger/schemas"
)

// SchemaIDs are the registry ids resolved at startup.
type SchemaIDs struct {
	ReportedV1      int
	ReportedV2      int
	SeverityChanged int
}

// Producer is an idempotent, transactional Kafka producer.
type Producer struct {
	client *kgo.Client
	sr     *schemareg.Client
	topic  string

	mu  sync.RWMutex
	ids SchemaIDs
}

// NewProducer builds a transactional producer. franz-go enables idempotence by
// default; the transactional id plus acks=all gives EOS v2 semantics.
func NewProducer(brokers []string, topic, txID string, sr *schemareg.Client) (*Producer, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.TransactionalID(txID),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerLinger(5*time.Millisecond),
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
		kgo.MaxBufferedRecords(200000),
	)
	if err != nil {
		return nil, err
	}
	return &Producer{client: client, sr: sr, topic: topic}, nil
}

// PrepareSchemas enforces BACKWARD compatibility and registers v1 before v2.
func (p *Producer) PrepareSchemas(ctx context.Context) (SchemaIDs, error) {
	if err := p.sr.WaitReady(ctx); err != nil {
		return SchemaIDs{}, err
	}
	for _, subject := range []string{schemas.SubjectReported, schemas.SubjectSeverityChange} {
		if err := p.sr.SetCompatibility(ctx, subject, "BACKWARD"); err != nil {
			return SchemaIDs{}, fmt.Errorf("set %s compatibility: %w", subject, err)
		}
	}
	v1, err := p.sr.Register(ctx, schemas.SubjectReported, schemas.ReportedV1)
	if err != nil {
		return SchemaIDs{}, fmt.Errorf("register reported v1: %w", err)
	}
	v2, err := p.sr.Register(ctx, schemas.SubjectReported, schemas.ReportedV2)
	if err != nil {
		return SchemaIDs{}, fmt.Errorf("register reported v2 (compatibility): %w", err)
	}
	sc, err := p.sr.Register(ctx, schemas.SubjectSeverityChange, schemas.SeverityChangedV1)
	if err != nil {
		return SchemaIDs{}, fmt.Errorf("register severity change v1: %w", err)
	}
	ids := SchemaIDs{ReportedV1: v1, ReportedV2: v2, SeverityChanged: sc}
	p.mu.Lock()
	p.ids = ids
	p.mu.Unlock()
	return ids, nil
}

// SchemaIDs returns the ids resolved by PrepareSchemas.
func (p *Producer) SchemaIDs() SchemaIDs {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.ids
}

// RecordReported encodes a report with the v1 or v2 writer schema.
func (p *Producer) RecordReported(r event.Reported, useV1 bool) (*kgo.Record, error) {
	ids := p.SchemaIDs()
	var schemaID int
	var schemaText string
	var payload []byte
	var err error
	if useV1 {
		if ids.ReportedV1 == 0 {
			return nil, fmt.Errorf("producer schemas not prepared")
		}
		schemaID = ids.ReportedV1
		schemaText = schemas.ReportedV1
		payload, err = schemareg.Marshal(schemaText, r.WireV1())
	} else {
		if ids.ReportedV2 == 0 {
			return nil, fmt.Errorf("producer schemas not prepared")
		}
		schemaID = ids.ReportedV2
		schemaText = schemas.ReportedV2
		payload, err = schemareg.Marshal(schemaText, r.WireV2())
	}
	if err != nil {
		return nil, fmt.Errorf("encode %s: %w", r.EventID, err)
	}
	return &kgo.Record{
		Topic:     p.topic,
		Key:       []byte(r.AggregateID),
		Value:     schemareg.Encode(schemaID, payload),
		Timestamp: r.OccurredAt,
		Headers:   []kgo.RecordHeader{{Key: "eventType", Value: []byte(r.EventType)}},
	}, nil
}

// RecordSeverityChanged encodes a severity change.
func (p *Producer) RecordSeverityChanged(sc event.SeverityChanged) (*kgo.Record, error) {
	ids := p.SchemaIDs()
	if ids.SeverityChanged == 0 {
		return nil, fmt.Errorf("producer schemas not prepared")
	}
	payload, err := schemareg.Marshal(schemas.SeverityChangedV1, sc.WireV1())
	if err != nil {
		return nil, fmt.Errorf("encode %s: %w", sc.EventID, err)
	}
	return &kgo.Record{
		Topic:     p.topic,
		Key:       []byte(sc.AggregateID),
		Value:     schemareg.Encode(ids.SeverityChanged, payload),
		Timestamp: sc.OccurredAt,
		Headers:   []kgo.RecordHeader{{Key: "eventType", Value: []byte(sc.EventType)}},
	}, nil
}

// ProduceBatch commits all records in one Kafka transaction.
func (p *Producer) ProduceBatch(ctx context.Context, records []*kgo.Record) error {
	if len(records) == 0 {
		return nil
	}
	if err := p.client.BeginTransaction(); err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	results := p.client.ProduceSync(ctx, records...)
	if err := results.FirstErr(); err != nil {
		abortCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_ = p.client.EndTransaction(abortCtx, kgo.TryAbort)
		cancel()
		return fmt.Errorf("produce: %w", err)
	}
	if err := p.client.EndTransaction(ctx, kgo.TryCommit); err != nil {
		return fmt.Errorf("commit transaction: %w", err)
	}
	return nil
}

// Close flushes and closes the client.
func (p *Producer) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = p.client.Flush(ctx)
	p.client.Close()
}
