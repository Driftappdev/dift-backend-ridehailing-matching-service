package inbound

import (
	"context"
	"fmt"

	eventdto "dift_backend_go/matching-service/internal/dto/event"
	eventport "dift_backend_go/matching-service/internal/interface/event"
	eventmapper "dift_backend_go/matching-service/internal/mapper/event"
	matchinghandler "dift_backend_go/matching-service/internal/service_logic/handler/matching"
	pb_order "dift_backend_go/matching-service/proto/pb/order"

	"google.golang.org/protobuf/proto"
)

type OrderRequestConsumerAdapter struct {
	topic    string
	consumer eventport.ConsumerBackend
	handler  *matchinghandler.EventHandler
}

var _ eventport.InboundAdapter = (*OrderRequestConsumerAdapter)(nil)
var _ eventport.MessageConsumer = (*OrderRequestConsumerAdapter)(nil)

func NewOrderRequestConsumerAdapter(topic string, consumer eventport.ConsumerBackend, handler *matchinghandler.EventHandler) *OrderRequestConsumerAdapter {
	return &OrderRequestConsumerAdapter{topic: topic, consumer: consumer, handler: handler}
}

func (a *OrderRequestConsumerAdapter) Start(ctx context.Context) error {
	if a.handler == nil {
		return nil
	}
	return a.consumer.Consume(ctx, func(key, value []byte) error {
		return a.ConsumeMessage(ctx, key, value)
	})
}

func (a *OrderRequestConsumerAdapter) ConsumeMessage(ctx context.Context, key, value []byte) error {
	var req pb_order.OrderMatchingRequest
	if err := proto.Unmarshal(value, &req); err != nil {
		return fmt.Errorf("unmarshal order request failed topic=%s: %w", a.topic, err)
	}
	var input eventdto.OrderRequestEvent = eventmapper.OrderRequestEventFromPB(&req, key)
	return a.handler.HandleOrderRequest(ctx, input)
}

func (a *OrderRequestConsumerAdapter) Close() error {
	return a.consumer.Close()
}
