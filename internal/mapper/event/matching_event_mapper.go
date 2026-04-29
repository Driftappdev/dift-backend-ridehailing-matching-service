package eventmapper

import (
	"errors"
	"strconv"
	"strings"
	"time"

	eventdto "dift_backend_go/matching-service/internal/dto/event"
	"dift_backend_go/matching-service/internal/model"
	matchingeventpb "dift_backend_go/matching-service/proto/matchingeventpb"
	pb_notification "dift_backend_go/matching-service/proto/pb/notification"
	pb_order "dift_backend_go/matching-service/proto/pb/order"
)

func ParseLatLng(location string) (float64, float64, error) {
	parts := strings.Split(location, ",")
	if len(parts) != 2 {
		return 0, 0, errors.New("invalid location format")
	}
	lat, err := strconv.ParseFloat(strings.TrimSpace(parts[0]), 64)
	if err != nil {
		return 0, 0, err
	}
	lng, err := strconv.ParseFloat(strings.TrimSpace(parts[1]), 64)
	if err != nil {
		return 0, 0, err
	}
	return lat, lng, nil
}

func OrderRequestEventFromPB(req *pb_order.OrderMatchingRequest, key []byte) eventdto.OrderRequestEvent {
	if req == nil {
		return eventdto.OrderRequestEvent{}
	}
	orderID := req.GetOrderId()
	if orderID == "" && len(key) > 0 {
		orderID = string(key)
	}

	pickupLat, pickupLng, _ := ParseLatLng(req.GetPickupLocation())
	dropoffLat, dropoffLng, _ := ParseLatLng(req.GetDropoffLocation())

	return eventdto.OrderRequestEvent{
		OrderID: orderID,
		UserID:  req.GetUserId(),
		Pickup: eventdto.LocationDTO{
			Lat:     pickupLat,
			Lng:     pickupLng,
			Address: req.GetPickupAddress(),
		},
		Dropoff: eventdto.LocationDTO{
			Lat:     dropoffLat,
			Lng:     dropoffLng,
			Address: req.GetDropoffAddress(),
		},
		CarType:       req.GetCarType(),
		FinalTotal:    req.GetFinalTotal(),
		Distance:      req.GetDistance(),
		RoutePolyline: req.GetRoutePolyline(),
	}
}

func DriverDecisionEventFromPB(evt *matchingeventpb.DriverDecisionEvent) eventdto.DriverDecisionEvent {
	if evt == nil {
		return eventdto.DriverDecisionEvent{}
	}

	action := eventdto.DriverDecisionCancel
	switch evt.GetAction() {
	case matchingeventpb.DriverDecisionAction_DRIVER_DECISION_ACTION_ACCEPT:
		action = eventdto.DriverDecisionAccept
	case matchingeventpb.DriverDecisionAction_DRIVER_DECISION_ACTION_REJECT:
		action = eventdto.DriverDecisionReject
	}

	return eventdto.DriverDecisionEvent{
		RouteID:  evt.GetRouteId(),
		DriverID: evt.GetDriverId(),
		Action:   action,
	}
}

func PassengerCancelEventFromPB(evt *matchingeventpb.PassengerCancelRequest) eventdto.PassengerCancelEvent {
	if evt == nil {
		return eventdto.PassengerCancelEvent{}
	}
	return eventdto.PassengerCancelEvent{
		OrderID: evt.GetOrderId(),
		UserID:  evt.GetUserId(),
	}
}

func OrderRequestToModel(in eventdto.OrderRequestEvent) model.OrderRequest {
	return model.OrderRequest{
		OrderID:       in.OrderID,
		UserID:        in.UserID,
		Pickup:        model.Location{Lat: in.Pickup.Lat, Lng: in.Pickup.Lng, Address: in.Pickup.Address},
		Dropoff:       model.Location{Lat: in.Dropoff.Lat, Lng: in.Dropoff.Lng, Address: in.Dropoff.Address},
		CarType:       in.CarType,
		FinalTotal:    in.FinalTotal,
		Distance:      in.Distance,
		RoutePolyline: in.RoutePolyline,
		RawPickup:     locationString(in.Pickup.Lat, in.Pickup.Lng),
		RawDropoff:    locationString(in.Dropoff.Lat, in.Dropoff.Lng),
	}
}

func DriverDecisionToModel(in eventdto.DriverDecisionEvent) model.DriverDecision {
	action := model.DriverDecisionCancel
	switch in.Action {
	case eventdto.DriverDecisionAccept:
		action = model.DriverDecisionAccept
	case eventdto.DriverDecisionReject:
		action = model.DriverDecisionReject
	}
	return model.DriverDecision{
		RouteID:  in.RouteID,
		DriverID: in.DriverID,
		Action:   action,
	}
}

func PassengerCancelToModel(in eventdto.PassengerCancelEvent) model.PassengerCancel {
	return model.PassengerCancel{
		OrderID: in.OrderID,
		UserID:  in.UserID,
	}
}

func NotificationPBFromModel(in model.NotificationEvent) *pb_notification.NotificationEvent {
	return NotificationPBFromDTO(NotificationDTOFromModel(in))
}

func NotificationDTOFromModel(in model.NotificationEvent) eventdto.NotificationEvent {
	return eventdto.NotificationEvent{
		RouteID: in.RouteID,
		UserID:  in.UserID,
		Status:  in.Status,
		Driver: eventdto.DriverDTO{
			DriverID:  in.Driver.DriverID,
			Name:      in.Driver.Name,
			AvatarURL: in.Driver.AvatarURL,
			CarPlate:  in.Driver.CarPlate,
			CarType:   in.Driver.CarType,
		},
		Pickup:                  eventdto.LocationDTO{Lat: in.Pickup.Lat, Lng: in.Pickup.Lng, Address: in.Pickup.Address},
		Dropoff:                 eventdto.LocationDTO{Lat: in.Dropoff.Lat, Lng: in.Dropoff.Lng, Address: in.Dropoff.Address},
		Price:                   in.Price,
		DistanceDriverToPickup:  in.DistanceDriverToPickup,
		DistancePickupToDropoff: in.DistancePickupToDropoff,
		DurationTotalSec:        in.DurationTotalSec,
		RoutePolyline:           in.RoutePolyline,
		Timestamp:               in.Timestamp,
	}
}

func NotificationPBFromDTO(in eventdto.NotificationEvent) *pb_notification.NotificationEvent {
	return &pb_notification.NotificationEvent{
		RouteId: in.RouteID,
		UserId:  in.UserID,
		Status:  in.Status,
		Driver: &pb_notification.DriverInfo{
			DriverId:  in.Driver.DriverID,
			Name:      in.Driver.Name,
			AvatarUrl: in.Driver.AvatarURL,
			CarPlate:  in.Driver.CarPlate,
			CarType:   in.Driver.CarType,
		},
		PickupLocation:          &pb_notification.Location{Lat: in.Pickup.Lat, Lng: in.Pickup.Lng, Address: in.Pickup.Address},
		DropoffLocation:         &pb_notification.Location{Lat: in.Dropoff.Lat, Lng: in.Dropoff.Lng, Address: in.Dropoff.Address},
		Price:                   in.Price,
		DistanceDriverToPickup:  in.DistanceDriverToPickup,
		DistancePickupToDropoff: in.DistancePickupToDropoff,
		DurationTotalSec:        in.DurationTotalSec,
		RoutePolyline:           in.RoutePolyline,
		Timestamp:               in.Timestamp,
	}
}

func NotificationModelFromPB(in *pb_notification.NotificationEvent) model.NotificationEvent {
	if in == nil {
		return model.NotificationEvent{}
	}
	return model.NotificationEvent{
		RouteID: in.GetRouteId(),
		UserID:  in.GetUserId(),
		Status:  in.GetStatus(),
		Driver: model.Driver{
			DriverID:  in.GetDriver().GetDriverId(),
			Name:      in.GetDriver().GetName(),
			CarType:   in.GetDriver().GetCarType(),
			CarPlate:  in.GetDriver().GetCarPlate(),
			AvatarURL: in.GetDriver().GetAvatarUrl(),
		},
		Pickup:                  model.Location{Lat: in.GetPickupLocation().GetLat(), Lng: in.GetPickupLocation().GetLng(), Address: in.GetPickupLocation().GetAddress()},
		Dropoff:                 model.Location{Lat: in.GetDropoffLocation().GetLat(), Lng: in.GetDropoffLocation().GetLng(), Address: in.GetDropoffLocation().GetAddress()},
		Price:                   in.GetPrice(),
		DistanceDriverToPickup:  in.GetDistanceDriverToPickup(),
		DistancePickupToDropoff: in.GetDistancePickupToDropoff(),
		DurationTotalSec:        in.GetDurationTotalSec(),
		RoutePolyline:           in.GetRoutePolyline(),
		Timestamp:               in.GetTimestamp(),
	}
}

func OrderUpdatePBFromModel(in model.OrderUpdateEvent) *matchingeventpb.OrderUpdateEvent {
	return OrderUpdatePBFromDTO(OrderUpdateDTOFromModel(in))
}

func OrderUpdateDTOFromModel(in model.OrderUpdateEvent) eventdto.OrderUpdateEvent {
	return eventdto.OrderUpdateEvent{
		OrderID:                 in.OrderID,
		Status:                  in.Status,
		DriverID:                in.DriverID,
		DriverName:              in.DriverName,
		DriverAvatarURL:         in.DriverAvatarURL,
		CarPlate:                in.CarPlate,
		CarType:                 in.CarType,
		Pickup:                  eventdto.LocationDTO{Lat: in.Pickup.Lat, Lng: in.Pickup.Lng, Address: in.Pickup.Address},
		Dropoff:                 eventdto.LocationDTO{Lat: in.Dropoff.Lat, Lng: in.Dropoff.Lng, Address: in.Dropoff.Address},
		DistancePickupToDropoff: in.DistancePickupToDropoff,
		DurationTotal:           in.DurationTotal,
		RoutePolyline:           in.RoutePolyline,
		Price:                   in.Price,
		Timestamp:               in.Timestamp,
	}
}

func OrderUpdatePBFromDTO(in eventdto.OrderUpdateEvent) *matchingeventpb.OrderUpdateEvent {
	return &matchingeventpb.OrderUpdateEvent{
		OrderId:                 in.OrderID,
		Status:                  in.Status,
		DriverId:                in.DriverID,
		DriverName:              in.DriverName,
		DriverAvatarUrl:         in.DriverAvatarURL,
		CarPlate:                in.CarPlate,
		CarType:                 in.CarType,
		PickupLat:               in.Pickup.Lat,
		PickupLng:               in.Pickup.Lng,
		PickupAddress:           in.Pickup.Address,
		DropoffLat:              in.Dropoff.Lat,
		DropoffLng:              in.Dropoff.Lng,
		DropoffAddress:          in.Dropoff.Address,
		DistancePickupToDropoff: in.DistancePickupToDropoff,
		DurationTotal:           in.DurationTotal,
		RoutePolyline:           in.RoutePolyline,
		Price:                   in.Price,
		Timestamp:               in.Timestamp,
	}
}

func DriverAssignmentPBFromModel(in model.DriverAssignmentEvent) *matchingeventpb.DriverAssignmentEvent {
	return DriverAssignmentPBFromDTO(DriverAssignmentDTOFromModel(in))
}

func DriverAssignmentDTOFromModel(in model.DriverAssignmentEvent) eventdto.DriverAssignmentEvent {
	return eventdto.DriverAssignmentEvent{
		RouteID:   in.RouteID,
		DriverID:  in.DriverID,
		Status:    in.Status,
		UserID:    in.UserID,
		Pickup:    eventdto.LocationDTO{Lat: in.Pickup.Lat, Lng: in.Pickup.Lng, Address: in.Pickup.Address},
		Dropoff:   eventdto.LocationDTO{Lat: in.Dropoff.Lat, Lng: in.Dropoff.Lng, Address: in.Dropoff.Address},
		Price:     in.Price,
		Timestamp: in.Timestamp,
	}
}

func DriverAssignmentPBFromDTO(in eventdto.DriverAssignmentEvent) *matchingeventpb.DriverAssignmentEvent {
	return &matchingeventpb.DriverAssignmentEvent{
		RouteId:         in.RouteID,
		DriverId:        in.DriverID,
		Status:          in.Status,
		UserId:          in.UserID,
		PickupLocation:  &matchingeventpb.Location{Lat: in.Pickup.Lat, Lng: in.Pickup.Lng, Address: in.Pickup.Address},
		DropoffLocation: &matchingeventpb.Location{Lat: in.Dropoff.Lat, Lng: in.Dropoff.Lng, Address: in.Dropoff.Address},
		Price:           in.Price,
		Timestamp:       in.Timestamp,
	}
}

func NewOrderNotMatched(orderID string) model.OrderUpdateEvent {
	return model.OrderUpdateEvent{
		OrderID:   orderID,
		Status:    "not_matched",
		Timestamp: time.Now().Unix(),
	}
}

func locationString(lat, lng float64) string {
	return strconv.FormatFloat(lat, 'f', -1, 64) + "," + strconv.FormatFloat(lng, 'f', -1, 64)
}
