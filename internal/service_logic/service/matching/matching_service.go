package matching

import (
	"context"
	"errors"
	"time"

	eventport "dift_backend_go/matching-service/internal/interface/event"
	locationport "dift_backend_go/matching-service/internal/interface/location"
	repositoryport "dift_backend_go/matching-service/internal/interface/repository"
	serviceport "dift_backend_go/matching-service/internal/interface/service/matching"
	coreservice "dift_backend_go/matching-service/internal/service"

	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

type SelectionCriteria = coreservice.SelectionCriteria

type MatchingService struct {
	domainService serviceport.MatchingService
	inbound       []eventport.InboundAdapter
}

func NewMatchingService(
	logger *zap.Logger,
	stateRepo repositoryport.MatchingStateRepository,
	driverLocator locationport.DriverLocator,
	rideMgr coreservice.RideManagerInterface,
	driverSel coreservice.DriverSelectorInterface,
	legacyPub eventport.NotificationPublisher,
	orderPub eventport.OrderUpdatePublisher,
	driverPub eventport.DriverAssignmentPublisher,
	cacheTTL time.Duration,
	maxRetry int,
	retryInterval time.Duration,
) serviceport.MatchingService {
	return coreservice.NewMatchingService(
		logger,
		stateRepo,
		driverLocator,
		rideMgr,
		driverSel,
		legacyPub,
		orderPub,
		driverPub,
		cacheTTL,
		maxRetry,
		retryInterval,
	)
}

func NewMatchingRuntimeService(
	domainService serviceport.MatchingService,
	inbound ...eventport.InboundAdapter,
) *MatchingService {
	return &MatchingService{
		domainService: domainService,
		inbound:       inbound,
	}
}

func (s *MatchingService) StartService(ctx context.Context) error {
	if s.domainService == nil {
		return errors.New("matching domain service not initialized")
	}
	if len(s.inbound) == 0 {
		return errors.New("matching inbound adapters not initialized")
	}

	g, gCtx := errgroup.WithContext(ctx)
	for _, adapter := range s.inbound {
		inboundAdapter := adapter
		if inboundAdapter == nil {
			continue
		}
		g.Go(func() error {
			return inboundAdapter.Start(gCtx)
		})
	}

	if err := g.Wait(); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}

var NewRideManager = func(ctx context.Context, logger *zap.Logger, ttl time.Duration) coreservice.RideManagerInterface {
	return coreservice.NewRideManager(ctx, logger, ttl)
}

var NewDriverSelector = func(logger *zap.Logger, criteria SelectionCriteria) coreservice.DriverSelectorInterface {
	return coreservice.NewDriverSelector(logger, criteria)
}
