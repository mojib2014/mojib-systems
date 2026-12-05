package kafka

import (
	"context"
	"errors"
	"fmt"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Admin owns topic lifecycle and offset lookups.
type Admin struct {
	client *kgo.Client
	adm    *kadm.Client
}

// NewAdmin connects an admin client.
func NewAdmin(brokers []string) (*Admin, error) {
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return nil, err
	}
	return &Admin{client: client, adm: kadm.NewClient(client)}, nil
}

// EnsureTopics creates the event and DLQ topics if they do not exist.
func (a *Admin) EnsureTopics(ctx context.Context, topic, dlq string, partitions int32) error {
	eventConfigs := map[string]*string{
		"cleanup.policy": strPtr("delete"),
		"retention.ms":   strPtr("604800000"),
	}
	if _, err := a.adm.CreateTopic(ctx, partitions, 1, eventConfigs, topic); err != nil &&
		!errors.Is(err, kerr.TopicAlreadyExists) {
		return fmt.Errorf("create topic %s: %w", topic, err)
	}
	dlqConfigs := map[string]*string{
		"cleanup.policy": strPtr("delete"),
		"retention.ms":   strPtr("1209600000"),
	}
	if _, err := a.adm.CreateTopic(ctx, partitions, 1, dlqConfigs, dlq); err != nil &&
		!errors.Is(err, kerr.TopicAlreadyExists) {
		return fmt.Errorf("create topic %s: %w", dlq, err)
	}
	return nil
}

// DeleteTopic removes a topic, ignoring a missing topic.
func (a *Admin) DeleteTopic(ctx context.Context, topic string) error {
	_, err := a.adm.DeleteTopic(ctx, topic)
	if err != nil && !errors.Is(err, kerr.UnknownTopicOrPartition) {
		return err
	}
	return nil
}

// EndOffset returns the high watermark of partition 0.
func (a *Admin) EndOffset(ctx context.Context, topic string) (int64, error) {
	offsets, err := a.adm.ListEndOffsets(ctx, topic)
	if err != nil {
		return 0, err
	}
	off, ok := offsets.Lookup(topic, 0)
	if !ok {
		return 0, fmt.Errorf("topic %s partition 0 not found", topic)
	}
	if off.Err != nil {
		return 0, off.Err
	}
	return off.Offset, nil
}

// Close closes the admin client.
func (a *Admin) Close() { a.client.Close() }

func strPtr(s string) *string { return &s }
