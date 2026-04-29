package eventport

import "context"

type MessageConsumer interface {
	ConsumeMessage(ctx context.Context, key, value []byte) error
}

type InboundAdapter interface {
	Start(ctx context.Context) error
	Close() error
}

type ConsumerBackend interface {
	Consume(ctx context.Context, handler func(key, value []byte) error) error
	Close() error
}
