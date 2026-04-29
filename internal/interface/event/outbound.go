package eventport

import (
	"context"

	"dift_backend_go/matching-service/internal/model"
)

type NotificationPublisher interface {
	PublishLegacyNotification(ctx context.Context, key string, evt model.NotificationEvent) error
	Close() error
}

type OrderUpdatePublisher interface {
	PublishOrderUpdate(ctx context.Context, key string, evt model.OrderUpdateEvent) error
	Close() error
}

type DriverAssignmentPublisher interface {
	PublishDriverAssignment(ctx context.Context, key string, evt model.DriverAssignmentEvent) error
	Close() error
}

type PublisherBackend interface {
	Publish(ctx context.Context, key string, value []byte) error
	Close() error
}
