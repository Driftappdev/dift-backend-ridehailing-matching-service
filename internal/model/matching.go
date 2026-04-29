package model

type Location struct {
	Lat     float64 `json:"lat"`
	Lng     float64 `json:"lng"`
	Address string  `json:"address,omitempty"`
}

type Driver struct {
	DriverID        string   `json:"driver_id"`
	Name            string   `json:"name,omitempty"`
	CarType         string   `json:"car_type,omitempty"`
	CarPlate        string   `json:"car_plate,omitempty"`
	AvatarURL       string   `json:"avatar_url,omitempty"`
	CurrentLocation Location `json:"current_location,omitempty"`
	ActiveRides     int      `json:"active_rides,omitempty"`
	Rating          float64  `json:"rating,omitempty"`
}

type MatchResultStatus string

const (
	MatchResultSuccess  MatchResultStatus = "success"
	MatchResultNoDriver MatchResultStatus = "no_driver"
)

type MatchResult struct {
	OrderID                 string            `json:"order_id"`
	UserID                  string            `json:"user_id"`
	Status                  MatchResultStatus `json:"status"`
	Driver                  Driver            `json:"driver"`
	Pickup                  Location          `json:"pickup"`
	Dropoff                 Location          `json:"dropoff"`
	Price                   float64           `json:"price"`
	DistanceDriverToPickup  float64           `json:"distance_driver_to_pickup"`
	DistancePickupToDropoff float64           `json:"distance_pickup_to_dropoff"`
	DurationTotalSec        int32             `json:"duration_total_sec"`
	RoutePolyline           string            `json:"route_polyline"`
	TimestampUnix           int64             `json:"timestamp_unix"`
}
