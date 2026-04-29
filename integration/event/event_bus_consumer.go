package event

import (
	"context"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
	"go.uber.org/zap"
)

// EventBusConsumer implements consumer using NATS queue subscription.
type EventBusConsumer struct {
	conn       *nats.Conn
	sub        *nats.Subscription
	logger     *zap.Logger
	retryDelay time.Duration
	topic      string
	groupID    string
}

func NewEventBusConsumer(brokers []string, topic, groupID string, logger *zap.Logger, retryDelay time.Duration) *EventBusConsumer {
	if logger == nil {
		panic("logger cannot be nil")
	}
	if retryDelay <= 0 {
		retryDelay = 200 * time.Millisecond
	}
	url := "nats://localhost:4222"
	if len(brokers) > 0 {
		url = normalizeNATSURL(brokers[0])
	}
	nc, err := nats.Connect(url, nats.Name("matching-service-event-consumer"))
	if err != nil {
		panic(fmt.Sprintf("failed to connect nats: %v", err))
	}
	return &EventBusConsumer{conn: nc, logger: logger, retryDelay: retryDelay, topic: topic, groupID: groupID}
}

func (k *EventBusConsumer) Consume(ctx context.Context, handler func(key, value []byte) error) error {
	queue := k.groupID
	if queue == "" {
		queue = "matching-service"
	}
	var err error
	k.sub, err = k.conn.QueueSubscribe(k.topic, queue, func(msg *nats.Msg) {
		key := []byte(msg.Header.Get("x-event-key"))
		if err := handler(key, msg.Data); err != nil {
			k.logger.Error("event handler error", zap.String("subject", k.topic), zap.Error(err))
		}
	})
	if err != nil {
		return err
	}
	<-ctx.Done()
	return ctx.Err()
}

func (k *EventBusConsumer) Close() error {
	if k.sub != nil {
		_ = k.sub.Unsubscribe()
	}
	if k.conn != nil {
		k.conn.FlushTimeout(2 * time.Second)
		k.conn.Close()
	}
	return nil
}
