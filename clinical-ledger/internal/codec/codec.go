// Package codec decodes Confluent wire-format Avro records into validated,
// redacted ledger items. The live projector and the rebuild share it so replay
// cannot drift from live processing.
package codec

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/event"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/schemareg"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/store"
)

// Decoder resolves writer schemas by id and upcasts to the current shape.
type Decoder struct {
	sr    *schemareg.Client
	mu    sync.RWMutex
	cache map[int]string
}

// New returns a decoder backed by sr.
func New(sr *schemareg.Client) *Decoder {
	return &Decoder{sr: sr, cache: make(map[int]string)}
}

// Decode validates and redacts one record.
func (d *Decoder) Decode(ctx context.Context, rec *kgo.Record) (store.Item, error) {
	schemaID, payload, err := schemareg.Decode(rec.Value)
	if err != nil {
		return store.Item{}, err
	}
	schemaText, err := d.schema(ctx, schemaID)
	if err != nil {
		return store.Item{}, err
	}
	m, err := schemareg.UnmarshalMap(schemaText, payload)
	if err != nil {
		return store.Item{}, err
	}
	et, _ := m["eventType"].(string)
	switch et {
	case event.TypeReported:
		r, err := event.UpcastReported(m)
		if err != nil {
			return store.Item{}, err
		}
		if err := event.ValidateReported(r); err != nil {
			return store.Item{}, err
		}
		r = event.RedactReported(r)
		body, err := json.Marshal(r)
		if err != nil {
			return store.Item{}, err
		}
		return store.Item{
			EventID: r.EventID, EventType: r.EventType, SchemaVersion: r.SchemaVersion,
			AggregateID: r.AggregateID, OccurredAt: r.OccurredAt, Actor: r.Actor,
			Partition: rec.Partition, Offset: rec.Offset, Payload: body, Reported: &r,
		}, nil
	case event.TypeSeverityChanged:
		sc, err := event.UpcastSeverityChanged(m)
		if err != nil {
			return store.Item{}, err
		}
		if err := event.ValidateSeverityChanged(sc); err != nil {
			return store.Item{}, err
		}
		body, err := json.Marshal(sc)
		if err != nil {
			return store.Item{}, err
		}
		return store.Item{
			EventID: sc.EventID, EventType: sc.EventType, SchemaVersion: sc.SchemaVersion,
			AggregateID: sc.AggregateID, OccurredAt: sc.OccurredAt, Actor: sc.Actor,
			Partition: rec.Partition, Offset: rec.Offset, Payload: body, SeverityChanged: &sc,
		}, nil
	default:
		return store.Item{}, fmt.Errorf("unknown eventType %q", et)
	}
}

func (d *Decoder) schema(ctx context.Context, id int) (string, error) {
	d.mu.RLock()
	text, ok := d.cache[id]
	d.mu.RUnlock()
	if ok {
		return text, nil
	}
	text, err := d.sr.Schema(ctx, id)
	if err != nil {
		return "", fmt.Errorf("fetch schema %d: %w", id, err)
	}
	d.mu.Lock()
	d.cache[id] = text
	d.mu.Unlock()
	return text, nil
}
