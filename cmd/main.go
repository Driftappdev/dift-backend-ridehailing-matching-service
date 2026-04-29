package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"dift_backend_go/matching-service/config/appconfig"
	"dift_backend_go/matching-service/integration/cache"
	"dift_backend_go/matching-service/integration/event"
	cacheadapter "dift_backend_go/matching-service/internal/adapter/cache"
	eventinbound "dift_backend_go/matching-service/internal/adapter/event/inbound"
	eventoutbound "dift_backend_go/matching-service/internal/adapter/event/outbound"
	locationadapter "dift_backend_go/matching-service/internal/adapter/location"
	repositoryadapter "dift_backend_go/matching-service/internal/adapter/repository"
	handlerlogic "dift_backend_go/matching-service/internal/service_logic/handler/matching"
	matchingsvc "dift_backend_go/matching-service/internal/service_logic/service/matching"
	"dift_backend_go/matching-service/internal/servicecore"
	eventing "dift_backend_go/matching-service/internal/servicecore/eventing"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

func setupLogger(level string) *zap.Logger {
	var zapLevel zapcore.Level
	if err := zapLevel.UnmarshalText([]byte(level)); err != nil {
		zapLevel = zap.InfoLevel
	}
	cfg := zap.Config{
		Level:             zap.NewAtomicLevelAt(zapLevel),
		Development:       false,
		Encoding:          "json",
		DisableStacktrace: true,
		EncoderConfig: zapcore.EncoderConfig{
			TimeKey:      "ts",
			LevelKey:     "level",
			MessageKey:   "msg",
			CallerKey:    "caller",
			EncodeLevel:  zapcore.LowercaseLevelEncoder,
			EncodeTime:   zapcore.ISO8601TimeEncoder,
			EncodeCaller: zapcore.ShortCallerEncoder,
		},
		OutputPaths:      []string{"stdout"},
		ErrorOutputPaths: []string{"stderr"},
	}
	logger, err := cfg.Build()
	if err != nil {
		log.Fatalf("Failed to initialize logger: %v", err)
	}
	return logger
}

func main() {
	configPath := "./config/appconfig/config.yaml"
	if envPath := os.Getenv("CONFIG_PATH"); envPath != "" {
		configPath = envPath
	}
	cfg := appconfig.LoadConfig(configPath)

	logger := setupLogger(cfg.Logging.Level).With(zap.String("service", "matching-service"))
	defer logger.Sync()

	health := servicecore.HealthController("matching-service", "v1")
	logger.Info("Service health", zap.String("service", health.Service), zap.String("version", health.Version), zap.String("status", health.Status))

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Infra: cache
	redisInfra, err := cache.NewRedisClient(cfg.Redis.URL, cfg.Redis.Password, cfg.Redis.DB, logger)
	if err != nil {
		logger.Fatal("Failed to connect Redis", zap.Error(err))
	}
	defer redisInfra.Close()

	cacheAdapter := cacheadapter.NewRedisCacheAdapter(redisInfra)
	stateRepo := repositoryadapter.NewMatchingStateCacheRepository(cacheAdapter, cfg.Cache.TTL)

	// Infra: event bus
	legacyPubInfra := event.NewEventBusPublisher(cfg.EventBus.Brokers, cfg.EventBus.LegacyMatchingTopic, logger, cfg.Retry.MaxAttempts, cfg.Retry.Interval)
	orderPubInfra := event.NewEventBusPublisher(cfg.EventBus.Brokers, cfg.EventBus.OrderUpdateTopic, logger, cfg.Retry.MaxAttempts, cfg.Retry.Interval)
	driverAssignmentPubInfra := event.NewEventBusPublisher(cfg.EventBus.Brokers, cfg.EventBus.DriverAssignmentTopic, logger, cfg.Retry.MaxAttempts, cfg.Retry.Interval)

	requestConsInfra := event.NewEventBusConsumer(cfg.EventBus.Brokers, cfg.EventBus.MatchingRequestTopic, cfg.EventBus.GroupID, logger, cfg.Retry.Interval)
	passengerCancelConsInfra := event.NewEventBusConsumer(cfg.EventBus.Brokers, cfg.EventBus.PassengerCancelTopic, cfg.EventBus.GroupID+"-passenger-cancel", logger, cfg.Retry.Interval)

	reliableLegacyPubInfra, err := eventing.NewReliablePublisherBackend(legacyPubInfra, logger, "legacy-publisher")
	if err != nil {
		logger.Fatal("Failed to initialize reliable legacy publisher", zap.Error(err))
	}
	reliableOrderPubInfra, err := eventing.NewReliablePublisherBackend(orderPubInfra, logger, "order-publisher")
	if err != nil {
		logger.Fatal("Failed to initialize reliable order publisher", zap.Error(err))
	}
	reliableDriverAssignmentPubInfra, err := eventing.NewReliablePublisherBackend(driverAssignmentPubInfra, logger, "driver-assignment-publisher")
	if err != nil {
		logger.Fatal("Failed to initialize reliable driver assignment publisher", zap.Error(err))
	}
	defer reliableLegacyPubInfra.Close()
	defer reliableOrderPubInfra.Close()
	defer reliableDriverAssignmentPubInfra.Close()

	reliableRequestConsInfra, err := eventing.NewReliableConsumerBackend(requestConsInfra, logger, "matching-request-consumer")
	if err != nil {
		logger.Fatal("Failed to initialize reliable request consumer", zap.Error(err))
	}
	reliablePassengerCancelConsInfra, err := eventing.NewReliableConsumerBackend(passengerCancelConsInfra, logger, "passenger-cancel-consumer")
	if err != nil {
		logger.Fatal("Failed to initialize reliable passenger cancel consumer", zap.Error(err))
	}
	defer reliableRequestConsInfra.Close()
	defer reliablePassengerCancelConsInfra.Close()

	legacyPub := eventoutbound.NewLegacyNotificationPublisherAdapter(reliableLegacyPubInfra)
	orderPub := eventoutbound.NewOrderUpdatePublisherAdapter(reliableOrderPubInfra)
	driverAssignmentPub := eventoutbound.NewDriverAssignmentPublisherAdapter(reliableDriverAssignmentPubInfra)
	driverLocator := locationadapter.NewRedisGeoClientAdapter(redisInfra.Raw(), logger, cfg.Redis.GeoKey)

	rideManager := matchingsvc.NewRideManager(ctx, logger, cfg.Cache.TTL)
	driverSelector := matchingsvc.NewDriverSelector(logger, matchingsvc.SelectionCriteria{MaxDistanceKm: 10})

	domainService := matchingsvc.NewMatchingService(
		logger,
		stateRepo,
		driverLocator,
		rideManager,
		driverSelector,
		legacyPub,
		orderPub,
		driverAssignmentPub,
		cfg.Cache.TTL,
		cfg.Retry.MaxAttempts,
		cfg.Retry.Interval,
	)

	eventHandler := handlerlogic.NewEventHandler(domainService)
	requestInbound := eventinbound.NewOrderRequestConsumerAdapter(cfg.EventBus.MatchingRequestTopic, reliableRequestConsInfra, eventHandler)
	passengerCancelInbound := eventinbound.NewPassengerCancelConsumerAdapter(cfg.EventBus.PassengerCancelTopic, reliablePassengerCancelConsInfra, eventHandler)

	svc := matchingsvc.NewMatchingRuntimeService(domainService, requestInbound, passengerCancelInbound)

	errCh := make(chan error, 1)
	go func() { errCh <- svc.StartService(ctx) }()

	select {
	case <-ctx.Done():
	case err := <-errCh:
		if err != nil && err != context.Canceled {
			logger.Error("Matching service stopped", zap.Error(err))
		}
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	<-shutdownCtx.Done()
}
