package eventdto

type LocationDTO struct {
	Lat     float64
	Lng     float64
	Address string
}

type OrderRequestEvent struct {
	OrderID       string
	UserID        string
	Pickup        LocationDTO
	Dropoff       LocationDTO
	CarType       string
	FinalTotal    float64
	Distance      float64
	RoutePolyline string
}

type DriverDecisionAction string

const (
	DriverDecisionAccept DriverDecisionAction = "accept"
	DriverDecisionReject DriverDecisionAction = "reject"
	DriverDecisionCancel DriverDecisionAction = "cancel"
)

type DriverDecisionEvent struct {
	RouteID  string
	DriverID string
	Action   DriverDecisionAction
}

type PassengerCancelEvent struct {
	OrderID string
	UserID  string
}

type DriverDTO struct {
	DriverID  string
	Name      string
	CarType   string
	CarPlate  string
	AvatarURL string
}

type NotificationEvent struct {
	RouteID                 string
	UserID                  string
	Status                  string
	Driver                  DriverDTO
	Pickup                  LocationDTO
	Dropoff                 LocationDTO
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
	Pickup                  LocationDTO
	Dropoff                 LocationDTO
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
	Pickup    LocationDTO
	Dropoff   LocationDTO
	Price     float64
	Timestamp int64
}
