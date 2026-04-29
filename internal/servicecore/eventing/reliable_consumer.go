package eventing

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"sync"
	"time"

	eventport "dift_backend_go/matching-service/internal/interface/event"
	"dift_backend_go/matching-service/internal/servicecore/queue"

	"go.uber.org/zap"
)

type ReliableConsumerBackend struct {
	raw    eventport.ConsumerBackend
	inbox  *queue.Inbox
	dlq    *queue.DLQ
	logger *zap.Logger
	once   sync.Once
}

var _ eventport.ConsumerBackend = (*ReliableConsumerBackend)(nil)

func NewReliableConsumerBackend(
	raw eventport.ConsumerBackend,
	logger *zap.Logger,
	component string,
) (*ReliableConsumerBackend, error) {
	if raw == nil {
		return nil, fmt.Errorf("raw consumer is required")
	}

	inbox := queue.NewInbox(queue.InboxConfig{
		DedupeEnabled:      true,
		DefaultMaxAttempts: 3,
		Log:                newQueueLogger(logger.With(zap.String("component", component))),
	})

	dlq, err := queue.NewDLQ(queue.DLQConfig{
		Storage:         queue.NewInMemoryDLQStorage(),
		Log:             newQueueLogger(logger.With(zap.String("component", component), zap.String("subsystem", "dlq"))),
		DefaultTTL:      24 * time.Hour,
		PoisonThreshold: 3,
		ReplayInbox:     inbox,
	})
	if err != nil {
		return nil, err
	}

	return &ReliableConsumerBackend{
		raw:    raw,
		inbox:  inbox,
		dlq:    dlq,
		logger: logger.With(zap.String("component", component)),
	}, nil
}

func (c *ReliableConsumerBackend) Consume(ctx context.Context, handler func(key, value []byte) error) error {
	if handler == nil {
		return nil
	}

	errCh := make(chan error, 1)
	c.once.Do(func() {
		go c.startWorker(ctx, handler)
	})

	go func() {
		errCh <- c.raw.Consume(ctx, func(key, value []byte) error {
			msg := &queue.Message{
				ID:          buildConsumerMessageID(key, value),
				SenderID:    "event-bus",
				Topic:       "matching.inbound",
				Priority:    queue.PriorityHigh,
				Body:        append([]byte(nil), value...),
				MaxAttempts: 3,
				Metadata: map[string]string{
					"event_key": string(key),
				},
				Timestamp: time.Now().UTC(),
			}
			return c.inbox.Submit(msg)
		})
	}()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-errCh:
		if err != nil && !errors.Is(err, context.Canceled) {
			return err
		}
		return err
	}
}

func (c *ReliableConsumerBackend) Close() error {
	if c.inbox != nil {
		if err := c.inbox.Close(); err != nil && !errors.Is(err, queue.ErrInboxClosed) {
			c.logger.Warn("failed to close inbox", zap.Error(err))
		}
	}
	if c.dlq != nil {
		c.dlq.Close()
	}
	if c.raw != nil {
		return c.raw.Close()
	}
	return nil
}

func (c *ReliableConsumerBackend) startWorker(ctx context.Context, handler func(key, value []byte) error) {
	for {
		msg, err := c.inbox.Consume(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, queue.ErrInboxClosed) {
				return
			}
			c.logger.Error("inbox consume failed", zap.Error(err))
			return
		}

		msg.Attempts++
		key := []byte(msg.Metadata["event_key"])
		if err := handler(key, msg.Body); err != nil {
			c.logger.Warn("matching handler failed", zap.String("message_id", msg.ID), zap.Int("attempts", msg.Attempts), zap.Error(err))
			if msg.Attempts >= msg.MaxAttempts {
				dlqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				_ = c.dlq.Send(dlqCtx, msg, err)
				cancel()
				continue
			}
			requeue := *msg
			if requeue.Priority < queue.PriorityLow {
				requeue.Priority++
			}
			if submitErr := c.inbox.Submit(&requeue); submitErr != nil {
				c.logger.Error("requeue failed", zap.String("message_id", requeue.ID), zap.Error(submitErr))
			}
		}
	}
}

func buildConsumerMessageID(key, value []byte) string {
	h := fnv.New64a()
	_, _ = h.Write(key)
	_, _ = h.Write(value)
	return fmt.Sprintf("%x", h.Sum64())
}
