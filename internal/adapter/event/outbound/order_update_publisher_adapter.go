package outbound

import (
	"context"

	eventdto "dift_backend_go/matching-service/internal/dto/event"
	eventport "dift_backend_go/matching-service/internal/interface/event"
	eventmapper "dift_backend_go/matching-service/internal/mapper/event"
	"dift_backend_go/matching-service/internal/model"

	"google.golang.org/protobuf/proto"
)

type OrderUpdatePublisherAdapter struct {
	publisher eventport.PublisherBackend
}

var _ eventport.OrderUpdatePublisher = (*OrderUpdatePublisherAdapter)(nil)

func NewOrderUpdatePublisherAdapter(publisher eventport.PublisherBackend) *OrderUpdatePublisherAdapter {
	return &OrderUpdatePublisherAdapter{publisher: publisher}
}

func (a *OrderUpdatePublisherAdapter) PublishOrderUpdate(ctx context.Context, key string, evt model.OrderUpdateEvent) error {
	dtoPayload := eventmapper.OrderUpdateDTOFromModel(evt)
	var msg eventdto.OrderUpdateEvent = dtoPayload
	payload, err := proto.Marshal(eventmapper.OrderUpdatePBFromDTO(msg))
	if err != nil {
		return err
	}
	return a.publisher.Publish(ctx, key, payload)
}

func (a *OrderUpdatePublisherAdapter) Close() error {
	return a.publisher.Close()
}
