package eventing

import (
	"context"
	"fmt"
	"time"

	eventport "dift_backend_go/matching-service/internal/interface/event"
	"dift_backend_go/matching-service/internal/servicecore/queue"

	"go.uber.org/zap"
)

type ReliablePublisherBackend struct {
	raw    eventport.PublisherBackend
	outbox *queue.Outbox
	logger *zap.Logger
}

var _ eventport.PublisherBackend = (*ReliablePublisherBackend)(nil)

func NewReliablePublisherBackend(
	raw eventport.PublisherBackend,
	logger *zap.Logger,
	component string,
) (*ReliablePublisherBackend, error) {
	if raw == nil {
		return nil, fmt.Errorf("raw publisher is required")
	}

	outbox, err := queue.NewOutbox(queue.OutboxConfig{
		Relay: func(ctx context.Context, batch []*queue.Message) error {
			for _, msg := range batch {
				key := ""
				if msg.Metadata != nil {
					key = msg.Metadata["event_key"]
				}
				if err := raw.Publish(ctx, key, msg.Body); err != nil {
					return err
				}
			}
			return nil
		},
		Log:                 newQueueLogger(logger.With(zap.String("component", component))),
		ReloadPending:       false,
		WorkerCount:         2,
		MaxBatchSize:        32,
		BatchLingerDuration: 10 * time.Millisecond,
		MaxRelayAttempts:    5,
	})
	if err != nil {
		return nil, err
	}

	return &ReliablePublisherBackend{
		raw:    raw,
		outbox: outbox,
		logger: logger.With(zap.String("component", component)),
	}, nil
}

func (p *ReliablePublisherBackend) Publish(ctx context.Context, key string, value []byte) error {
	msg := &queue.Message{
		ID:       fmt.Sprintf("%d-%s", time.Now().UnixNano(), key),
		SenderID: "matching-service",
		Topic:    "matching.event",
		Priority: queue.PriorityHigh,
		Body:     append([]byte(nil), value...),
		Metadata: map[string]string{
			"event_key": key,
		},
		Timestamp: time.Now().UTC(),
	}
	return p.outbox.Enqueue(ctx, msg)
}

func (p *ReliablePublisherBackend) Close() error {
	if p.outbox != nil {
		if err := p.outbox.Close(); err != nil {
			p.logger.Warn("failed to close outbox", zap.Error(err))
		}
	}
	if p.raw != nil {
		return p.raw.Close()
	}
	return nil
}
