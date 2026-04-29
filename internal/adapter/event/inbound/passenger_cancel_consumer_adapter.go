package inbound

import (
	"context"
	"fmt"

	eventdto "dift_backend_go/matching-service/internal/dto/event"
	eventport "dift_backend_go/matching-service/internal/interface/event"
	eventmapper "dift_backend_go/matching-service/internal/mapper/event"
	matchinghandler "dift_backend_go/matching-service/internal/service_logic/handler/matching"
	matchingeventpb "dift_backend_go/matching-service/proto/matchingeventpb"

	"google.golang.org/protobuf/proto"
)

type PassengerCancelConsumerAdapter struct {
	topic    string
	consumer eventport.ConsumerBackend
	handler  *matchinghandler.EventHandler
}

var _ eventport.InboundAdapter = (*PassengerCancelConsumerAdapter)(nil)
var _ eventport.MessageConsumer = (*PassengerCancelConsumerAdapter)(nil)

func NewPassengerCancelConsumerAdapter(topic string, consumer eventport.ConsumerBackend, handler *matchinghandler.EventHandler) *PassengerCancelConsumerAdapter {
	return &PassengerCancelConsumerAdapter{topic: topic, consumer: consumer, handler: handler}
}

func (a *PassengerCancelConsumerAdapter) Start(ctx context.Context) error {
	if a.handler == nil {
		return nil
	}
	return a.consumer.Consume(ctx, func(key, value []byte) error {
		return a.ConsumeMessage(ctx, key, value)
	})
}

func (a *PassengerCancelConsumerAdapter) ConsumeMessage(ctx context.Context, key, value []byte) error {
	var evt matchingeventpb.PassengerCancelRequest
	if err := proto.Unmarshal(value, &evt); err != nil {
		return fmt.Errorf("unmarshal passenger cancel failed topic=%s: %w", a.topic, err)
	}
	var input eventdto.PassengerCancelEvent = eventmapper.PassengerCancelEventFromPB(&evt)
	return a.handler.HandlePassengerCancel(ctx, input)
}

func (a *PassengerCancelConsumerAdapter) Close() error {
	return a.consumer.Close()
}
