package kafka

import (
	"context"

	"github.com/twmb/franz-go/pkg/kgo"
)

// RawProducer is a non-transactional producer for the DLQ and fault injection.
type RawProducer struct {
	client *kgo.Client
	topic  string
}

// NewRawProducer builds an acks=all producer for topic.
func NewRawProducer(brokers []string, topic string) (*RawProducer, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerLinger(0),
	)
	if err != nil {
		return nil, err
	}
	return &RawProducer{client: client, topic: topic}, nil
}

// Produce writes records synchronously. Records without a topic use the default.
func (p *RawProducer) Produce(ctx context.Context, records ...*kgo.Record) error {
	for _, r := range records {
		if r.Topic == "" {
			r.Topic = p.topic
		}
	}
	return p.client.ProduceSync(ctx, records...).FirstErr()
}

// Close flushes and closes the producer.
func (p *RawProducer) Close() { p.client.Close() }
