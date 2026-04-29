package service

import (
	"context"
	"errors"
	"sync"
	"time"

	"go.uber.org/zap"
)

// ================================================================
// RIDE STATUS ENUM
// ================================================================

type RideStatus string

const (
	Waiting         RideStatus = "waiting"
	Accepted        RideStatus = "accepted"
	InProgress      RideStatus = "in_progress"
	Completed       RideStatus = "completed"
	Canceled        RideStatus = "canceled"
	DriverCancelled RideStatus = "driver_cancelled"
)

// ================================================================
// RIDE MODEL
// ================================================================

type Ride struct {
	RouteID   string
	DriverID  string
	Status    RideStatus
	CreatedAt time.Time
	UpdatedAt time.Time
}

// ================================================================
// ERRORS
// ================================================================

var (
	ErrRideAlreadyExists = errors.New("ride already exists")
	ErrRideNotFound      = errors.New("ride not found")
)

// ================================================================
// INTERFACE
// ================================================================

type RideManagerInterface interface {
	CreateRide(ctx context.Context, routeID, driverID string) (*Ride, error)
	GetRide(ctx context.Context, routeID string) (*Ride, error)
	UpdateStatus(ctx context.Context, routeID string, status RideStatus) error
	DeleteRide(ctx context.Context, routeID string)
}

// ================================================================
// IMPLEMENTATION
// ================================================================

type RideManager struct {
	logger *zap.Logger
	rides  map[string]*Ride
	mu     sync.RWMutex
	ttl    time.Duration
}

// NewRideManager creates a new RideManager instance with optional TTL for auto-cleanup
func NewRideManager(ctx context.Context, logger *zap.Logger, ttl time.Duration) RideManagerInterface {
	if logger == nil {
		panic("logger cannot be nil")
	}
	rm := &RideManager{
		rides:  make(map[string]*Ride),
		ttl:    ttl,
		logger: logger,
	}
	if ttl > 0 {
		go rm.cleanupExpiredRides(ctx)
	}
	return rm
}

// ================================================================
// CORE METHODS
// ================================================================

func (rm *RideManager) CreateRide(ctx context.Context, routeID, driverID string) (*Ride, error) {
	rm.mu.Lock()
	defer rm.mu.Unlock()

	if _, exists := rm.rides[routeID]; exists {
		rm.logger.Warn("Ride already exists", zap.String("routeID", routeID))
		return nil, ErrRideAlreadyExists
	}

	ride := &Ride{
		RouteID:   routeID,
		DriverID:  driverID,
		Status:    Waiting,
		CreatedAt: time.Now(),
		UpdatedAt: time.Now(),
	}
	rm.rides[routeID] = ride
	rm.logger.Info("Ride created", zap.String("routeID", routeID), zap.String("driverID", driverID))
	return ride, nil
}

func (rm *RideManager) GetRide(ctx context.Context, routeID string) (*Ride, error) {
	rm.mu.RLock()
	defer rm.mu.RUnlock()

	ride, exists := rm.rides[routeID]
	if !exists {
		return nil, ErrRideNotFound
	}

	copy := *ride
	return &copy, nil
}

func (rm *RideManager) UpdateStatus(ctx context.Context, routeID string, status RideStatus) error {
	rm.mu.Lock()
	defer rm.mu.Unlock()

	ride, exists := rm.rides[routeID]
	if !exists {
		return ErrRideNotFound
	}

	ride.Status = status
	ride.UpdatedAt = time.Now()
	rm.logger.Info("Ride status updated", zap.String("routeID", routeID), zap.String("status", string(status)))
	return nil
}

func (rm *RideManager) DeleteRide(ctx context.Context, routeID string) {
	rm.mu.Lock()
	defer rm.mu.Unlock()
	delete(rm.rides, routeID)
	rm.logger.Info("Ride deleted", zap.String("routeID", routeID))
}

// ================================================================
// BACKGROUND CLEANUP
// ================================================================

func (rm *RideManager) cleanupExpiredRides(ctx context.Context) {
	if rm.ttl <= 0 {
		return
	}

	tickerInterval := rm.ttl / 10
	if tickerInterval < time.Minute {
		tickerInterval = time.Minute
	}

	ticker := time.NewTicker(tickerInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			rm.logger.Info("RideManager cleanup stopped due to context done")
			return
		case <-ticker.C:
			now := time.Now()
			rm.mu.Lock()
			for id, ride := range rm.rides {
				if ride.Status != InProgress && now.Sub(ride.CreatedAt) > rm.ttl {
					delete(rm.rides, id)
					rm.logger.Info("Expired ride removed", zap.String("routeID", id))
				}
			}
			rm.mu.Unlock()
		}
	}
}
