package service

import (
	"context"
	"errors"
	"math"
	"math/rand"
	"time"

	eventport "dift_backend_go/matching-service/internal/interface/event"
	locationport "dift_backend_go/matching-service/internal/interface/location"
	repositoryport "dift_backend_go/matching-service/internal/interface/repository"
	matchingport "dift_backend_go/matching-service/internal/interface/service/matching"
	"dift_backend_go/matching-service/internal/model"

	"go.uber.org/zap"
)

var (
	ErrInvalidRequestData = errors.New("invalid order request data")
	ErrNoSuitableDriver   = errors.New("no suitable driver found in range")
)

const (
	defaultInitialSearchRadiusKm = 2.0
	defaultMaxSearchRadiusKm     = 10.0
	maxGeoResults                = 50
	maxBackoffDelay              = 2 * time.Second
)

type MatchingService struct {
	logger                  *zap.Logger
	DriverLocator           locationport.DriverLocator
	StateRepo               repositoryport.MatchingStateRepository
	RideManager             RideManagerInterface
	DriverSelector          DriverSelectorInterface
	LegacyMatchingPublisher eventport.NotificationPublisher
	OrderPublisher          eventport.OrderUpdatePublisher
	DriverPublisher         eventport.DriverAssignmentPublisher
	CacheTTL                time.Duration
	MaxRetry                int
	RetryInterval           time.Duration
}

var _ matchingport.MatchingService = (*MatchingService)(nil)

func NewMatchingService(
	logger *zap.Logger,
	stateRepo repositoryport.MatchingStateRepository,
	driverLocator locationport.DriverLocator,
	rideMgr RideManagerInterface,
	driverSel DriverSelectorInterface,
	legacyPub eventport.NotificationPublisher,
	orderPub eventport.OrderUpdatePublisher,
	driverPub eventport.DriverAssignmentPublisher,
	cacheTTL time.Duration,
	maxRetry int,
	retryInterval time.Duration,
) *MatchingService {
	return &MatchingService{
		logger:                  logger,
		DriverLocator:           driverLocator,
		StateRepo:               stateRepo,
		RideManager:             rideMgr,
		DriverSelector:          driverSel,
		LegacyMatchingPublisher: legacyPub,
		OrderPublisher:          orderPub,
		DriverPublisher:         driverPub,
		CacheTTL:                cacheTTL,
		MaxRetry:                maxRetry,
		RetryInterval:           retryInterval,
	}
}

func (s *MatchingService) setMatchEnvelope(ctx context.Context, orderID string, payload model.NotificationEvent) (int64, error) {
	return s.StateRepo.SetMatchPayload(ctx, orderID, payload)
}

func (s *MatchingService) setOrderRequest(ctx context.Context, orderID string, req model.OrderRequest) error {
	return s.StateRepo.SetOrderRequest(ctx, orderID, req)
}

func (s *MatchingService) getOrderRequest(ctx context.Context, orderID string) (*model.OrderRequest, error) {
	req, err := s.StateRepo.GetOrderRequest(ctx, orderID)
	if err != nil || req.OrderID == "" {
		return nil, err
	}
	return &req, nil
}

func (s *MatchingService) getMatchPayloadFromCache(ctx context.Context, orderID string) (model.NotificationEvent, int64, error) {
	return s.StateRepo.GetMatchPayload(ctx, orderID)
}

func (s *MatchingService) markCancelled(ctx context.Context, routeID string) {
	_ = s.StateRepo.MarkCancelled(ctx, routeID)
}

func (s *MatchingService) isCancelled(ctx context.Context, routeID string) bool {
	v, err := s.StateRepo.IsCancelled(ctx, routeID)
	if err != nil {
		return false
	}
	return v
}

func (s *MatchingService) HandleOrderRequest(ctx context.Context, input model.OrderRequest) error {
	orderID := input.OrderID
	if orderID == "" {
		return nil
	}

	_ = s.setOrderRequest(ctx, orderID, input)
	if s.isCancelled(ctx, orderID) {
		return nil
	}

	driver, distance, duration, err := s.runMatchingWithRetry(ctx, input.Pickup.Lat, input.Pickup.Lng, nil)
	if err != nil || driver.DriverID == "" {
		s.publishMatchResult(ctx, input, "no_driver", model.Driver{}, 0, 0)
		return nil
	}

	go s.finalizeMatchAndPublish(ctx, driver, distance, duration, input)
	return nil
}

func (s *MatchingService) runMatchingWithRetry(ctx context.Context, originLat, originLng float64, excluded map[string]struct{}) (model.Driver, float64, int32, error) {
	var lastErr error
	origin := model.Location{Lat: originLat, Lng: originLng}
	initialRadius, radiusStep, maxRadius := s.searchRadiusConfig()

	for attempt := 1; attempt <= s.MaxRetry; attempt++ {
		if err := s.waitBeforeRetry(ctx, attempt); err != nil {
			return model.Driver{}, 0, 0, err
		}

		radius := initialRadius + float64(attempt-1)*radiusStep
		if radius > maxRadius {
			radius = maxRadius
		}

		findCtx, findCancel := context.WithTimeout(ctx, s.RetryInterval*2)
		drivers, err := s.DriverLocator.FindNearbyDrivers(findCtx, originLat, originLng, radius, maxGeoResults)
		findCancel()
		if err != nil || len(drivers) == 0 {
			lastErr = ErrNoSuitableDriver
			s.logger.Warn("matching retry find nearby failed",
				zap.Int("attempt", attempt),
				zap.Float64("radiusKm", radius),
				zap.Error(err),
			)
			continue
		}

		candidates := make([]model.Driver, 0, len(drivers))
		for _, d := range drivers {
			if excluded != nil {
				if _, found := excluded[d.DriverID]; found {
					continue
				}
			}
			candidates = append(candidates, d)
		}
		if len(candidates) == 0 {
			lastErr = ErrNoSuitableDriver
			s.logger.Warn("matching retry has no candidates after exclusion",
				zap.Int("attempt", attempt),
				zap.Float64("radiusKm", radius),
				zap.Int("excluded", len(excluded)),
			)
			continue
		}

		driver, distance, duration, err := s.selectBestCandidate(ctx, candidates, origin)
		if err != nil {
			lastErr = err
			continue
		}
		return driver, distance, duration, nil
	}

	return model.Driver{}, 0, 0, lastErr
}

func (s *MatchingService) selectBestCandidate(ctx context.Context, candidates []model.Driver, origin model.Location) (model.Driver, float64, int32, error) {
	_ = ctx
	if len(candidates) == 0 {
		return model.Driver{}, 0, 0, ErrNoSuitableDriver
	}

	best := s.DriverSelector.SelectDriver(candidates, origin.Lat, origin.Lng)
	if best.DriverID == "" {
		return model.Driver{}, 0, 0, ErrNoSuitableDriver
	}

	distanceKm := straightLineDistanceKm(origin, best.CurrentLocation)
	estimatedDurationSec := int32(math.Round((distanceKm / 30.0) * 3600.0))
	if estimatedDurationSec < 60 {
		estimatedDurationSec = 60
	}
	return best, distanceKm, estimatedDurationSec, nil
}

func (s *MatchingService) searchRadiusConfig() (initial float64, step float64, max float64) {
	max = defaultMaxSearchRadiusKm
	initial = defaultInitialSearchRadiusKm
	if initial > max {
		initial = max
	}

	if s.MaxRetry <= 1 {
		return initial, 0, max
	}

	step = (max - initial) / float64(s.MaxRetry-1)
	if step < 0.5 {
		step = 0.5
	}
	return initial, step, max
}

func (s *MatchingService) waitBeforeRetry(ctx context.Context, attempt int) error {
	if attempt <= 1 {
		return nil
	}

	delay := s.RetryInterval * time.Duration(1<<uint(attempt-2))
	if delay > maxBackoffDelay {
		delay = maxBackoffDelay
	}
	if delay <= 0 {
		delay = 100 * time.Millisecond
	}

	jitter := time.Duration(rand.Int63n(int64(delay / 2)))
	timer := time.NewTimer(delay + jitter)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (s *MatchingService) finalizeMatchAndPublish(ctx context.Context, driver model.Driver, distance float64, duration int32, req model.OrderRequest) {
	orderID := req.OrderID
	if orderID == "" || s.isCancelled(ctx, orderID) {
		return
	}

	if _, err := s.RideManager.CreateRide(ctx, orderID, driver.DriverID); err != nil && !errors.Is(err, ErrRideAlreadyExists) {
		s.logger.Warn("create ride state failed", zap.String("order_id", orderID), zap.String("driver_id", driver.DriverID), zap.Error(err))
	}

	s.publishMatchResult(ctx, req, "success", driver, distance, duration)
}

func (s *MatchingService) publishMatchResult(ctx context.Context, req model.OrderRequest, status string, driver model.Driver, distance float64, duration int32) {
	driverName := driver.Name
	if driverName == "" {
		driverName = driver.DriverID
	}

	evt := model.NotificationEvent{
		RouteID: req.OrderID,
		UserID:  req.UserID,
		Status:  status,
		Driver: model.Driver{
			DriverID:  driver.DriverID,
			Name:      driverName,
			CarType:   req.CarType,
			CarPlate:  driver.CarPlate,
			AvatarURL: driver.AvatarURL,
		},
		Pickup:                  req.Pickup,
		Dropoff:                 req.Dropoff,
		Price:                   req.FinalTotal,
		DistanceDriverToPickup:  distance,
		DistancePickupToDropoff: req.Distance,
		DurationTotalSec:        duration,
		RoutePolyline:           req.RoutePolyline,
		Timestamp:               time.Now().Unix(),
	}

	_, _ = s.setMatchEnvelope(ctx, req.OrderID, evt)
	if status != "success" && s.LegacyMatchingPublisher != nil {
		_ = s.LegacyMatchingPublisher.PublishLegacyNotification(ctx, req.OrderID, evt)
	}

	s.dispatchAfterMatch(ctx, evt)
}

func (s *MatchingService) dispatchAfterMatch(ctx context.Context, evt model.NotificationEvent) {
	if evt.RouteID == "" || s.isCancelled(ctx, evt.RouteID) {
		return
	}
	switch evt.Status {
	case "success":
		s.publishDriverAssignment(ctx, evt.RouteID, model.DriverAssignmentEvent{
			RouteID:   evt.RouteID,
			DriverID:  evt.Driver.DriverID,
			Status:    "assigned",
			UserID:    evt.UserID,
			Pickup:    evt.Pickup,
			Dropoff:   evt.Dropoff,
			Price:     evt.Price,
			Timestamp: evt.Timestamp,
		})
	case "no_driver":
		s.publishOrderUpdate(ctx, evt.RouteID, model.OrderUpdateEvent{
			OrderID:   evt.RouteID,
			Status:    "not_matched",
			Timestamp: evt.Timestamp,
		})
	}
}

func (s *MatchingService) HandlePassengerCancel(ctx context.Context, input model.PassengerCancel) error {
	if input.OrderID == "" {
		return nil
	}

	s.markCancelled(ctx, input.OrderID)
	return nil
}
func (s *MatchingService) publishOrderUpdate(ctx context.Context, key string, msg model.OrderUpdateEvent) {
	if s.OrderPublisher == nil {
		return
	}
	_ = s.OrderPublisher.PublishOrderUpdate(ctx, key, msg)
}

func (s *MatchingService) publishDriverAssignment(ctx context.Context, key string, msg model.DriverAssignmentEvent) {
	if s.DriverPublisher == nil {
		return
	}
	_ = s.DriverPublisher.PublishDriverAssignment(ctx, key, msg)
}

func straightLineDistanceKm(a, b model.Location) float64 {
	const earthRadiusKm = 6371.0
	lat1 := a.Lat * math.Pi / 180
	lat2 := b.Lat * math.Pi / 180
	dLat := (b.Lat - a.Lat) * math.Pi / 180
	dLng := (b.Lng - a.Lng) * math.Pi / 180

	sinLat := math.Sin(dLat / 2)
	sinLng := math.Sin(dLng / 2)
	x := sinLat*sinLat + math.Cos(lat1)*math.Cos(lat2)*sinLng*sinLng
	y := 2 * math.Atan2(math.Sqrt(x), math.Sqrt(1-x))
	return earthRadiusKm * y
}
