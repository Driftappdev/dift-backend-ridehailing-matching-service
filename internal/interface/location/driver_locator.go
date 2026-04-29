package locationport

import (
	"context"

	"dift_backend_go/matching-service/internal/model"
)

type DriverLocator interface {
	FindNearbyDrivers(ctx context.Context, lat, lng, radiusKm float64, maxResults int32) ([]model.Driver, error)
}
