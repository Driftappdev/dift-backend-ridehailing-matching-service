package model

type OrderRequest struct {
	OrderID       string
	UserID        string
	Pickup        Location
	Dropoff       Location
	CarType       string
	FinalTotal    float64
	Distance      float64
	RoutePolyline string
	RawPickup     string
	RawDropoff    string
}

type DriverDecisionAction string

const (
	DriverDecisionAccept DriverDecisionAction = "accept"
	DriverDecisionReject DriverDecisionAction = "reject"
	DriverDecisionCancel DriverDecisionAction = "cancel"
)

type DriverDecision struct {
	RouteID  string
	DriverID string
	Action   DriverDecisionAction
}

type PassengerCancel struct {
	OrderID string
	UserID  string
}

type NotificationEvent struct {
	RouteID                 string
	UserID                  string
	Status                  string
	Driver                  Driver
	Pickup                  Location
	Dropoff                 Location
	Price                   float64
	DistanceDriverToPickup  float64
	DistancePickupToDropoff float64
	DurationTotalSec        int32
	RoutePolyline           string
	Timestamp               int64
}

type OrderUpdateEvent struct {
	OrderID                 string
	Status                  string
	DriverID                string
	DriverName              string
	DriverAvatarURL         string
	CarPlate                string
	CarType                 string
	Pickup                  Location
	Dropoff                 Location
	DistancePickupToDropoff float64
	DurationTotal           int32
	RoutePolyline           string
	Price                   float64
	Timestamp               int64
}

type DriverAssignmentEvent struct {
	RouteID   string
	DriverID  string
	Status    string
	UserID    string
	Pickup    Location
	Dropoff   Location
	Price     float64
	Timestamp int64
}
