package locationadapter

import (
	"context"
	"strconv"
	"strings"
	"time"

	locationport "dift_backend_go/matching-service/internal/interface/location"
	"dift_backend_go/matching-service/internal/model"

	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

type RedisGeoClientAdapter struct {
	client *redis.Client
	logger *zap.Logger
	geoKey string
}

var _ locationport.DriverLocator = (*RedisGeoClientAdapter)(nil)

func NewRedisGeoClientAdapter(client *redis.Client, logger *zap.Logger, geoKey string) *RedisGeoClientAdapter {
	if strings.TrimSpace(geoKey) == "" {
		geoKey = "geo:drivers:realtime:matching"
	}
	return &RedisGeoClientAdapter{
		client: client,
		logger: logger,
		geoKey: geoKey,
	}
}

func (a *RedisGeoClientAdapter) FindNearbyDrivers(ctx context.Context, lat, lng, radiusKm float64, maxResults int32) ([]model.Driver, error) {
	queryCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	results, err := a.client.GeoRadius(queryCtx, a.geoKey, lng, lat, &redis.GeoRadiusQuery{
		Radius:    radiusKm,
		Unit:      "km",
		WithCoord: true,
		Count:     int(maxResults),
		Sort:      "ASC",
	}).Result()
	if err != nil {
		return nil, err
	}

	drivers := make([]model.Driver, 0, len(results))
	for _, item := range results {
		if item.GeoHash == 0 && item.Longitude == 0 && item.Latitude == 0 {
			continue
		}
		driverID := strings.TrimSpace(item.Name)
		if driverID == "" {
			continue
		}
		if _, err := strconv.ParseInt(driverID, 10, 64); err != nil {
			a.logger.Debug("skip non-numeric redis geo member", zap.String("driver_id", driverID), zap.Error(err))
			continue
		}

		drivers = append(drivers, model.Driver{
			DriverID: driverID,
			CurrentLocation: model.Location{
				Lat: item.Latitude,
				Lng: item.Longitude,
			},
		})
	}

	return drivers, nil
}
