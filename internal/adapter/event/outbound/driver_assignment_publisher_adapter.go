package outbound

import (
	"context"

	eventdto "dift_backend_go/matching-service/internal/dto/event"
	eventport "dift_backend_go/matching-service/internal/interface/event"
	eventmapper "dift_backend_go/matching-service/internal/mapper/event"
	"dift_backend_go/matching-service/internal/model"

	"google.golang.org/protobuf/proto"
)

type DriverAssignmentPublisherAdapter struct {
	publisher eventport.PublisherBackend
}

var _ eventport.DriverAssignmentPublisher = (*DriverAssignmentPublisherAdapter)(nil)

func NewDriverAssignmentPublisherAdapter(publisher eventport.PublisherBackend) *DriverAssignmentPublisherAdapter {
	return &DriverAssignmentPublisherAdapter{publisher: publisher}
}

func (a *DriverAssignmentPublisherAdapter) PublishDriverAssignment(ctx context.Context, key string, evt model.DriverAssignmentEvent) error {
	dtoPayload := eventmapper.DriverAssignmentDTOFromModel(evt)
	var msg eventdto.DriverAssignmentEvent = dtoPayload
	payload, err := proto.Marshal(eventmapper.DriverAssignmentPBFromDTO(msg))
	if err != nil {
		return err
	}
	return a.publisher.Publish(ctx, key, payload)
}

func (a *DriverAssignmentPublisherAdapter) Close() error {
	return a.publisher.Close()
}
