// Package app wires the runtime dependencies shared by the CLI commands.
package app

import (
	"context"
	"fmt"

	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/config"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/kafka"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/metrics"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/schemareg"
	"github.com/mojib2014/mojib-systems/clinical-ledger/internal/store"
)

// Runtime holds the resources owned by one command.
type Runtime struct {
	Cfg      config.Config
	Store    *store.Store
	SR       *schemareg.Client
	Admin    *kafka.Admin
	Producer *kafka.Producer
	DLQ      *kafka.RawProducer
	Metrics  *metrics.Metrics
}

// Bootstrap opens Postgres, waits for the schema registry, ensures topics and
// optionally prepares the transactional producer.
func Bootstrap(ctx context.Context, cfg config.Config, withProducer bool) (*Runtime, error) {
	rt := &Runtime{Cfg: cfg, Metrics: metrics.New()}

	st, err := store.Open(ctx, cfg.PostgresDSN)
	if err != nil {
		return nil, err
	}
	rt.Store = st
	if err := st.Migrate(ctx); err != nil {
		rt.Close()
		return nil, err
	}

	sr := schemareg.New(cfg.SchemaRegistryURL)
	if err := sr.WaitReady(ctx); err != nil {
		rt.Close()
		return nil, err
	}
	rt.SR = sr

	admin, err := kafka.NewAdmin(cfg.Brokers)
	if err != nil {
		rt.Close()
		return nil, err
	}
	rt.Admin = admin
	if err := admin.EnsureTopics(ctx, cfg.Topic, cfg.DLQTopic, 1); err != nil {
		rt.Close()
		return nil, err
	}

	if withProducer {
		prod, err := kafka.NewProducer(cfg.Brokers, cfg.Topic, cfg.TransactionalID, sr)
		if err != nil {
			rt.Close()
			return nil, err
		}
		rt.Producer = prod
		if _, err := prod.PrepareSchemas(ctx); err != nil {
			rt.Close()
			return nil, fmt.Errorf("prepare schemas: %w", err)
		}
	}

	dlq, err := kafka.NewRawProducer(cfg.Brokers, cfg.DLQTopic)
	if err != nil {
		rt.Close()
		return nil, err
	}
	rt.DLQ = dlq
	return rt, nil
}

// Close releases resources in reverse dependency order.
func (r *Runtime) Close() {
	if r.Producer != nil {
		r.Producer.Close()
	}
	if r.DLQ != nil {
		r.DLQ.Close()
	}
	if r.Admin != nil {
		r.Admin.Close()
	}
	if r.Store != nil {
		r.Store.Close()
	}
}
