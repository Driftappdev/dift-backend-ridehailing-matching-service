package matching

import (
	"context"

	eventdto "dift_backend_go/matching-service/internal/dto/event"
	serviceport "dift_backend_go/matching-service/internal/interface/service/matching"
	eventmapper "dift_backend_go/matching-service/internal/mapper/event"
)

type EventHandler struct {
	service serviceport.MatchingService
}

func NewEventHandler(
	service serviceport.MatchingService,
) *EventHandler {
	return &EventHandler{
		service: service,
	}
}

func (h *EventHandler) HandleOrderRequest(ctx context.Context, input eventdto.OrderRequestEvent) error {
	return h.service.HandleOrderRequest(ctx, eventmapper.OrderRequestToModel(input))
}

func (h *EventHandler) HandlePassengerCancel(ctx context.Context, input eventdto.PassengerCancelEvent) error {
	return h.service.HandlePassengerCancel(ctx, eventmapper.PassengerCancelToModel(input))
}
