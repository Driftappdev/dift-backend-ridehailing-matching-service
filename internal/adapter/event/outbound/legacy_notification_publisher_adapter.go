package outbound

import (
	"context"

	eventdto "dift_backend_go/matching-service/internal/dto/event"
	eventport "dift_backend_go/matching-service/internal/interface/event"
	eventmapper "dift_backend_go/matching-service/internal/mapper/event"
	"dift_backend_go/matching-service/internal/model"

	"google.golang.org/protobuf/proto"
)

type LegacyNotificationPublisherAdapter struct {
	publisher eventport.PublisherBackend
}

var _ eventport.NotificationPublisher = (*LegacyNotificationPublisherAdapter)(nil)

func NewLegacyNotificationPublisherAdapter(publisher eventport.PublisherBackend) *LegacyNotificationPublisherAdapter {
	return &LegacyNotificationPublisherAdapter{publisher: publisher}
}

func (a *LegacyNotificationPublisherAdapter) PublishLegacyNotification(ctx context.Context, key string, evt model.NotificationEvent) error {
	dtoPayload := eventmapper.NotificationDTOFromModel(evt)
	var msg eventdto.NotificationEvent = dtoPayload
	payload, err := proto.Marshal(eventmapper.NotificationPBFromDTO(msg))
	if err != nil {
		return err
	}
	return a.publisher.Publish(ctx, key, payload)
}

func (a *LegacyNotificationPublisherAdapter) Close() error {
	return a.publisher.Close()
}
