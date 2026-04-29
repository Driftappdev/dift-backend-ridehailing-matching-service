package event

import (
	"context"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
	"go.uber.org/zap"
)

// EventBusPublisher implements EventPublisher using NATS Core transport.
type EventBusPublisher struct {
	conn       *nats.Conn
	logger     *zap.Logger
	retryCount int
	retryDelay time.Duration
	topic      string
}

func NewEventBusPublisher(brokers []string, topic string, logger *zap.Logger, retryCount int, retryDelay time.Duration) *EventBusPublisher {
	if logger == nil {
		panic("logger cannot be nil")
	}
	if retryCount <= 0 {
		retryCount = 3
	}
	if retryDelay <= 0 {
		retryDelay = 200 * time.Millisecond
	}

	url := "nats://localhost:4222"
	if len(brokers) > 0 {
		url = normalizeNATSURL(brokers[0])
	}
	nc, err := nats.Connect(url, nats.Name("matching-service-event-publisher"))
	if err != nil {
		panic(fmt.Sprintf("failed to connect nats: %v", err))
	}

	return &EventBusPublisher{conn: nc, logger: logger, retryCount: retryCount, retryDelay: retryDelay, topic: topic}
}

func (p *EventBusPublisher) Publish(ctx context.Context, key string, value []byte) error {
	if len(value) == 0 {
		p.logger.Warn("event publish skipped: empty value", zap.String("key", key), zap.String("subject", p.topic))
		return nil
	}

	var lastErr error
	for attempt := 1; attempt <= p.retryCount; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}

		hdr := nats.Header{}
		if key != "" {
			hdr.Set("x-event-key", key)
		}
		err := p.conn.PublishMsg(&nats.Msg{Subject: p.topic, Header: hdr, Data: value})
		if err == nil {
			p.logger.Debug("event published", zap.String("key", key), zap.String("subject", p.topic), zap.Int("attempt", attempt))
			return nil
		}
		lastErr = err
		p.logger.Warn("event publish failed, retrying", zap.String("key", key), zap.String("subject", p.topic), zap.Int("attempt", attempt), zap.Error(err))
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(p.retryDelay * time.Duration(attempt)):
		}
	}
	return lastErr
}

func (p *EventBusPublisher) Close() error {
	if p.conn != nil {
		p.conn.Flush()
		p.conn.Close()
	}
	return nil
}

func normalizeNATSURL(addr string) string {
	if addr == "" {
		return "nats://localhost:4222"
	}
	if len(addr) >= 7 && (addr[:7] == "nats://" || addr[:6] == "tls://") {
		return addr
	}
	return "nats://" + addr
}
