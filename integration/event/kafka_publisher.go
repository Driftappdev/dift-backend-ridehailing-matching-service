package event

import (
	"time"

	"go.uber.org/zap"
)

// Backward-compatible alias for legacy constructor/type names.
type KafkaPublisher = EventBusPublisher

func NewKafkaPublisher(brokers []string, topic string, logger *zap.Logger, retryCount int, retryDelay time.Duration) *KafkaPublisher {
	return NewEventBusPublisher(brokers, topic, logger, retryCount, retryDelay)
}

