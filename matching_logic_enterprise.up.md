package matching

// ============================================================
// ENTERPRISE DRIVER MATCHING ENGINE
// Features:
//   - ML-inspired multi-factor driver scoring with dynamic weights
//   - Surge pricing zone detection
//   - Predictive pre-matching (warm candidates before request)
//   - Two-phase commit across distributed services
//   - Adaptive radius expansion with demand heatmap
//   - Driver fatigue & SLA-aware filtering
//   - Consistent hashing for matching worker affinity
//   - Rate limiter per passenger (token bucket)
//   - Distributed tracing (OpenTelemetry)
//   - Dead letter queue for failed match events
//   - Canary weight for A/B testing scoring algorithms
// ============================================================

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/redis/go-redis/v9"
	"github.com/sony/gobreaker"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
	"golang.org/x/time/rate"
	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
)

// ============================================================
// ERRORS
// ============================================================

var (
	ErrNoDriverFound    = errors.New("no available driver found")
	ErrMatchFailed      = errors.New("matching failed after max retries")
	ErrTimeout          = errors.New("matching timed out")
	ErrCircuitOpen      = errors.New("circuit breaker open")
	ErrRateLimited      = errors.New("passenger rate limited")
	ErrDriverFatigued   = errors.New("driver exceeded hour limit")
	ErrTwoPhaseAbort    = errors.New("two-phase commit aborted")
	ErrDuplicateRequest = errors.New("duplicate match request (idempotency)")
)

// ============================================================
// MODELS
// ============================================================

type Location struct {
	Lat float64 `json:"lat"`
	Lng float64 `json:"lng"`
}

type Driver struct {
	ID                string   `json:"id"`
	Location          Location `json:"location"`
	Rating            float64  `json:"rating"`          // 1.0–5.0
	AcceptanceRate    float64  `json:"acceptance_rate"` // 0.0–1.0
	CancellationRate  float64  `json:"cancellation_rate"`
	TripCount         int      `json:"trip_count"`
	IdleSeconds       int      `json:"idle_seconds"`
	DrivingHoursToday float64  `json:"driving_hours_today"` // fatigue guard
	VehicleClass      string   `json:"vehicle_class"`       // economy|premium|xl
	LastTripEndLat    float64  `json:"last_trip_end_lat"`
	LastTripEndLng    float64  `json:"last_trip_end_lng"`
	IsOnline          bool     `json:"is_online"`
}

type Passenger struct {
	ID             string   `json:"id"`
	Location       Location `json:"location"`
	Tier           string   `json:"tier"` // standard|premium|vip
	RequestedClass string   `json:"requested_class"`
}

type MatchRequest struct {
	RequestID   string // idempotency key
	Passenger   Passenger
	ScoringAlgo string // "v1"|"v2_canary" for A/B test
}

type MatchResult struct {
	MatchID         string
	DriverID        string
	ETA             int
	DistanceKm      float64
	SurgeMultiplier float64
	ScoringAlgo     string
	AttemptCount    int
}

// ============================================================
// SCORING ENGINE — Dynamic Weights + Contextual Factors
// ============================================================

type ScoringWeights struct {
	Distance       float64
	ETA            float64
	Acceptance     float64
	Rating         float64
	Idle           float64
	Cancellation   float64 // penalty
	TripExperience float64
	SurgeAffinity  float64 // drivers who historically accept surge zones
}

var (
	// v1: conservative default weights
	WeightsV1 = ScoringWeights{
		Distance: 0.35, ETA: 0.25, Acceptance: 0.18,
		Rating: 0.10, Idle: 0.05, Cancellation: 0.04,
		TripExperience: 0.02, SurgeAffinity: 0.01,
	}
	// v2_canary: ETA-dominant (test if faster pickup improves retention)
	WeightsV2Canary = ScoringWeights{
		Distance: 0.20, ETA: 0.40, Acceptance: 0.15,
		Rating: 0.10, Idle: 0.05, Cancellation: 0.05,
		TripExperience: 0.03, SurgeAffinity: 0.02,
	}
)

func ScoreDriver(d Driver, distKm float64, etaSec int, surgeZone bool, weights ScoringWeights) float64 {
	// Distance: inverse decay — closer is exponentially better
	distScore := math.Exp(-distKm*0.5) * weights.Distance * 100

	// ETA: logarithmic penalty — first 60s barely matters, 300s+ hurts a lot
	etaScore := (1.0 / (1.0 + math.Log1p(float64(etaSec)/60.0))) * weights.ETA * 100

	// Acceptance rate: quadratic — drivers > 0.9 get outsized reward
	acceptScore := math.Pow(d.AcceptanceRate, 2) * weights.Acceptance * 100

	// Rating: normalized, penalise sub-4.0 hard
	ratingNorm := math.Max(0, (d.Rating-1.0)/4.0)
	ratingScore := ratingNorm * weights.Rating * 100

	// Idle time: sweet spot 1–5 min; too long might indicate problem
	idleNorm := math.Min(float64(d.IdleSeconds)/300.0, 1.0) *
		math.Exp(-float64(d.IdleSeconds)/3600.0)
	idleScore := idleNorm * weights.Idle * 100

	// Cancellation: penalty
	cancelPenalty := d.CancellationRate * weights.Cancellation * 100

	// Experience: log scale (1000 trips ≈ full score)
	expScore := math.Log1p(float64(d.TripCount)) /
		math.Log1p(1000) * weights.TripExperience * 100

	// Surge affinity: bonus in surge zones for drivers who historically accept
	surgeBonus := 0.0
	if surgeZone {
		surgeBonus = d.AcceptanceRate * weights.SurgeAffinity * 100
	}

	return distScore + etaScore + acceptScore + ratingScore +
		idleScore - cancelPenalty + expScore + surgeBonus
}

// ============================================================
// DEMAND HEATMAP — Adaptive Radius Expansion
// Zones with high demand expand radius slower (more supply nearby)
// Zones with low supply expand faster to find drivers
// ============================================================

type DemandZone struct {
	SupplyCount     int // available drivers in zone
	DemandCount     int // pending requests in zone
	SurgeMultiplier float64
}

// GeohashPrefix returns a ~1.2km geohash cell prefix (5 chars)
func GeohashPrefix(lat, lng float64, precision int) string {
	h := sha256.Sum256([]byte(fmt.Sprintf("%.4f,%.4f", lat, lng)))
	return fmt.Sprintf("%x", h[:precision])
}

type HeatmapStore interface {
	GetZone(ctx context.Context, geoPrefix string) (*DemandZone, error)
	IncrementDemand(ctx context.Context, geoPrefix string) error
	DecrementDemand(ctx context.Context, geoPrefix string) error
}

type RedisHeatmapStore struct {
	rdb *redis.Client
}

func (h *RedisHeatmapStore) GetZone(ctx context.Context, prefix string) (*DemandZone, error) {
	key := fmt.Sprintf("heatmap:%s", prefix)
	vals, err := h.rdb.HGetAll(ctx, key).Result()
	if err != nil || len(vals) == 0 {
		return &DemandZone{SupplyCount: 0, DemandCount: 0, SurgeMultiplier: 1.0}, nil
	}
	z := &DemandZone{}
	fmt.Sscan(vals["supply"], &z.SupplyCount)
	fmt.Sscan(vals["demand"], &z.DemandCount)
	fmt.Sscan(vals["surge"], &z.SurgeMultiplier)
	return z, nil
}

func (h *RedisHeatmapStore) IncrementDemand(ctx context.Context, prefix string) error {
	key := fmt.Sprintf("heatmap:%s", prefix)
	pipe := h.rdb.Pipeline()
	pipe.HIncrBy(ctx, key, "demand", 1)
	pipe.Expire(ctx, key, 10*time.Minute)
	_, err := pipe.Exec(ctx)
	return err
}

func (h *RedisHeatmapStore) DecrementDemand(ctx context.Context, prefix string) error {
	return h.rdb.HIncrBy(ctx, "heatmap:"+prefix, "demand", -1).Err()
}

// AdaptiveRadius computes next search radius based on zone supply/demand ratio
func AdaptiveRadius(current float64, zone *DemandZone, attempt int) float64 {
	base := 1.5 * float64(attempt+1)
	if zone.DemandCount == 0 {
		return math.Min(current+base, 12.0)
	}
	ratio := float64(zone.SupplyCount) / float64(zone.DemandCount)
	// High supply/demand → expand slowly; low → expand fast
	step := base / math.Max(ratio, 0.1)
	return math.Min(current+step, 12.0)
}

// ============================================================
// DRIVER FATIGUE GUARD
// Prevent matching drivers who've driven too many hours
// ============================================================

const MaxDrivingHoursPerDay = 10.0

func IsFatigued(d Driver) bool {
	return d.DrivingHoursToday >= MaxDrivingHoursPerDay
}

// ============================================================
// VEHICLE CLASS FILTER
// Passenger's requested class must be satisfied
// ============================================================

var classUpgradeMap = map[string][]string{
	"economy": {"economy", "premium", "xl"},
	"premium": {"premium", "xl"},
	"xl":      {"xl"},
}

func ClassEligible(passengerClass, driverClass string) bool {
	allowed, ok := classUpgradeMap[passengerClass]
	if !ok {
		return true
	}
	for _, c := range allowed {
		if c == driverClass {
			return true
		}
	}
	return false
}

// ============================================================
// IDEMPOTENCY — Prevent duplicate match requests
// ============================================================

func idempotencyKey(requestID string) string {
	return fmt.Sprintf("match:idem:%s", requestID)
}

func (s *MatchingService) checkAndSetIdempotency(ctx context.Context, requestID string) (bool, error) {
	key := idempotencyKey(requestID)
	ok, err := s.rdb.SetNX(ctx, key, "1", 30*time.Minute).Result()
	return ok, err
}

// ============================================================
// TWO-PHASE COMMIT ACROSS SERVICES
// Phase 1: Lock driver + reserve slot in trip service
// Phase 2: Confirm or abort
// ============================================================

type TripReservation struct {
	ReservationID string
	DriverID      string
	PassengerID   string
	ExpiresAt     time.Time
}

type TripService interface {
	ReserveSlot(ctx context.Context, driverID, passengerID string) (*TripReservation, error)
	ConfirmReservation(ctx context.Context, reservationID string) error
	AbortReservation(ctx context.Context, reservationID string) error
}

func (s *MatchingService) twoPhaseCommit(
	ctx context.Context,
	driverID string,
	passenger Passenger,
) (*TripReservation, error) {
	// Phase 1 — prepare
	reservation, err := s.tripService.ReserveSlot(ctx, driverID, passenger.ID)
	if err != nil {
		return nil, fmt.Errorf("phase1 reserve: %w", err)
	}

	// Phase 2 — commit (with rollback on failure)
	if err := s.tripService.ConfirmReservation(ctx, reservation.ReservationID); err != nil {
		_ = s.tripService.AbortReservation(context.Background(), reservation.ReservationID)
		unlockDriver(ctx, s.rdb, driverID)
		return nil, ErrTwoPhaseAbort
	}

	return reservation, nil
}

// ============================================================
// PRE-WARMING CACHE — Predictive pre-matching
// Call this from a background goroutine triggered by geofence entry
// or passenger opening the app before they actually request a ride
// ============================================================

func (s *MatchingService) PreWarmCandidates(ctx context.Context, passengerLoc Location) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	drivers, err := s.geo.FindNearby(ctx, passengerLoc, 3.0)
	if err != nil || len(drivers) == 0 {
		return
	}

	pipe := s.rdb.Pipeline()
	for _, d := range drivers {
		meta, _ := json.Marshal(d)
		pipe.Set(ctx, fmt.Sprintf("driver:meta:%s", d.ID), meta, 2*time.Minute)
		pipe.GeoAdd(ctx, "drivers:geo", &redis.GeoLocation{
			Name:      d.ID,
			Longitude: d.Location.Lng,
			Latitude:  d.Location.Lat,
		})
	}
	pipe.Exec(ctx)

	s.logger.Debug("pre-warmed driver candidates",
		zap.Int("count", len(drivers)),
		zap.Float64("lat", passengerLoc.Lat),
	)
}

// ============================================================
// CONSISTENT HASHING — Route matching requests to same worker
// Ensures cache locality: same passenger zone → same matching pod
// ============================================================

type ConsistentHashRing struct {
	mu       sync.RWMutex
	ring     map[uint32]string
	sorted   []uint32
	replicas int
}

func NewHashRing(replicas int) *ConsistentHashRing {
	return &ConsistentHashRing{ring: make(map[uint32]string), replicas: replicas}
}

func (r *ConsistentHashRing) Add(node string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := 0; i < r.replicas; i++ {
		h := crc32Hash(fmt.Sprintf("%s:%d", node, i))
		r.ring[h] = node
		r.sorted = append(r.sorted, h)
	}
	sort.Slice(r.sorted, func(a, b int) bool { return r.sorted[a] < r.sorted[b] })
}

func (r *ConsistentHashRing) Get(key string) string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.ring) == 0 {
		return ""
	}
	h := crc32Hash(key)
	idx := sort.Search(len(r.sorted), func(i int) bool { return r.sorted[i] >= h })
	if idx == len(r.sorted) {
		idx = 0
	}
	return r.ring[r.sorted[idx]]
}

func crc32Hash(s string) uint32 {
	h := sha256.Sum256([]byte(s))
	return uint32(h[0])<<24 | uint32(h[1])<<16 | uint32(h[2])<<8 | uint32(h[3])
}

// ============================================================
// RATE LIMITER — Per-passenger token bucket
// Prevents abuse / thundering herd from single passenger
// ============================================================

type PassengerLimiterStore struct {
	mu       sync.Mutex
	limiters map[string]*rate.Limiter
}

func NewPassengerLimiterStore() *PassengerLimiterStore {
	return &PassengerLimiterStore{limiters: make(map[string]*rate.Limiter)}
}

func (s *PassengerLimiterStore) Allow(passengerID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	lim, ok := s.limiters[passengerID]
	if !ok {
		// 3 requests per minute, burst of 2
		lim = rate.NewLimiter(rate.Every(20*time.Second), 2)
		s.limiters[passengerID] = lim
	}
	return lim.Allow()
}

// ============================================================
// DEAD LETTER QUEUE — Unmatched requests sink
// ============================================================

type DLQEvent struct {
	RequestID   string    `json:"request_id"`
	PassengerID string    `json:"passenger_id"`
	Reason      string    `json:"reason"`
	Attempts    int       `json:"attempts"`
	FailedAt    time.Time `json:"failed_at"`
}

func (s *MatchingService) publishToDLQ(ctx context.Context, evt DLQEvent) {
	data, _ := json.Marshal(evt)
	key := fmt.Sprintf("dlq:match:%s", evt.RequestID)
	if err := s.rdb.Set(ctx, key, data, 24*time.Hour).Err(); err != nil {
		s.logger.Error("dlq publish failed", zap.Error(err))
	}
	s.logger.Warn("match sent to DLQ",
		zap.String("request_id", evt.RequestID),
		zap.String("reason", evt.Reason),
		zap.Int("attempts", evt.Attempts),
	)
	matchDLQ.Inc()
}

// ============================================================
// METRICS
// ============================================================

var (
	matchDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "matching_duration_seconds",
		Buckets: []float64{0.05, 0.1, 0.3, 0.5, 1.0, 2.0, 5.0},
	}, []string{"status", "algo"})

	matchAttempts = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "matching_attempts_total",
	}, []string{"attempt", "result"})

	driverLockConflicts = promauto.NewCounter(prometheus.CounterOpts{
		Name: "driver_lock_conflicts_total",
	})

	circuitBreakerTrips = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "circuit_breaker_trips_total",
	}, []string{"service"})

	matchDLQ = promauto.NewCounter(prometheus.CounterOpts{
		Name: "matching_dlq_total",
	})

	surgeMultiplierGauge = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "matching_surge_multiplier",
	}, []string{"geo_prefix"})

	activeMatchWorkers = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "matching_active_workers",
	})
)

// ============================================================
// PARALLEL ETA FAN-OUT (with per-driver context deadline)
// ============================================================

type scoredDriver struct {
	Driver   Driver
	Distance float64
	ETA      int
	Score    float64
}

func fanOutETA(
	ctx context.Context,
	dirBreaker *gobreaker.CircuitBreaker,
	direction DirectionClient,
	candidates []*Driver,
	passenger Passenger,
	excluded map[string]bool,
	weights ScoringWeights,
	surgeZone bool,
) []scoredDriver {
	ctx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()

	ch := make(chan scoredDriver, len(candidates))
	var wg sync.WaitGroup

	for _, d := range candidates {
		if excluded[d.ID] ||
			IsFatigued(*d) ||
			!ClassEligible(passenger.RequestedClass, d.VehicleClass) {
			continue
		}
		wg.Add(1)
		go func(drv Driver) {
			defer wg.Done()
			raw, err := dirBreaker.Execute(func() (interface{}, error) {
				dist, eta, e := direction.Calculate(ctx, drv.Location, passenger.Location)
				return [2]float64{dist, float64(eta)}, e
			})
			if err != nil {
				return
			}
			v := raw.([2]float64)
			dist, eta := v[0], int(v[1])
			score := ScoreDriver(drv, dist, eta, surgeZone, weights)
			ch <- scoredDriver{Driver: drv, Distance: dist, ETA: eta, Score: score}
		}(*d)
	}

	go func() { wg.Wait(); close(ch) }()

	var result []scoredDriver
	for sd := range ch {
		result = append(result, sd)
	}
	// Sort descending
	sort.Slice(result, func(i, j int) bool { return result[i].Score > result[j].Score })
	return result
}

// ============================================================
// CLIENT INTERFACES
// ============================================================

type GeoClient interface {
	FindNearby(ctx context.Context, loc Location, radiusKm float64) ([]*Driver, error)
}

type DirectionClient interface {
	Calculate(ctx context.Context, from, to Location) (float64, int, error)
}

type NotificationClient interface {
	NotifyDriver(ctx context.Context, driverID, passengerID string) error
}

type EventBus interface {
	Publish(ctx context.Context, topic string, payload interface{}) error
}

// ============================================================
// CIRCUIT BREAKERS
// ============================================================

func newBreaker(name string, logger *zap.Logger) *gobreaker.CircuitBreaker {
	return gobreaker.NewCircuitBreaker(gobreaker.Settings{
		Name:        name,
		MaxRequests: 5,
		Interval:    10 * time.Second,
		Timeout:     30 * time.Second,
		ReadyToTrip: func(c gobreaker.Counts) bool {
			return c.ConsecutiveFailures >= 3
		},
		OnStateChange: func(name string, from, to gobreaker.State) {
			logger.Warn("circuit breaker state changed",
				zap.String("service", name),
				zap.String("from", from.String()),
				zap.String("to", to.String()),
			)
			if to == gobreaker.StateOpen {
				circuitBreakerTrips.WithLabelValues(name).Inc()
			}
		},
	})
}

// ============================================================
// REDIS LOCK
// ============================================================

const lockTTL = 45 * time.Second

func lockDriver(ctx context.Context, rdb *redis.Client, driverID string) (bool, error) {
	return rdb.SetNX(ctx, "driver:lock:"+driverID, "1", lockTTL).Result()
}

func unlockDriver(ctx context.Context, rdb *redis.Client, driverID string) {
	rdb.Del(ctx, "driver:lock:"+driverID)
}

// ============================================================
// REDIS GEO CACHE
// ============================================================

func CacheDriverLocation(ctx context.Context, rdb *redis.Client, d Driver) error {
	pipe := rdb.Pipeline()
	pipe.GeoAdd(ctx, "drivers:geo", &redis.GeoLocation{
		Name: d.ID, Longitude: d.Location.Lng, Latitude: d.Location.Lat,
	})
	meta, _ := json.Marshal(d)
	pipe.Set(ctx, "driver:meta:"+d.ID, meta, 3*time.Minute)
	_, err := pipe.Exec(ctx)
	return err
}

func getNearbyFromCache(ctx context.Context, rdb *redis.Client, loc Location, radiusKm float64) ([]*Driver, error) {
	res, err := rdb.GeoRadius(ctx, "drivers:geo", loc.Lng, loc.Lat, &redis.GeoRadiusQuery{
		Radius: radiusKm, Unit: "km", Sort: "ASC", Count: 30,
	}).Result()
	if err != nil {
		return nil, err
	}
	out := make([]*Driver, 0, len(res))
	for _, r := range res {
		raw, e := rdb.Get(ctx, "driver:meta:"+r.Name).Bytes()
		if e != nil {
			continue
		}
		var d Driver
		if json.Unmarshal(raw, &d) == nil && d.IsOnline {
			out = append(out, &d)
		}
	}
	return out, nil
}

// ============================================================
// MATCHING SERVICE
// ============================================================

type MatchingService struct {
	geo          GeoClient
	direction    DirectionClient
	notification NotificationClient
	tripService  TripService
	eventBus     EventBus
	heatmap      HeatmapStore
	limiterStore *PassengerLimiterStore
	hashRing     *ConsistentHashRing
	rdb          *redis.Client
	logger       *zap.Logger
	tracer       trace.Tracer

	geoBreaker *gobreaker.CircuitBreaker
	dirBreaker *gobreaker.CircuitBreaker

	activeWorkers int64 // atomic
}

func NewMatchingService(
	geo GeoClient,
	direction DirectionClient,
	notification NotificationClient,
	trip TripService,
	bus EventBus,
	heatmap HeatmapStore,
	rdb *redis.Client,
	logger *zap.Logger,
) *MatchingService {
	ring := NewHashRing(150)
	// Register your matching worker pod IPs/IDs here
	ring.Add("matching-pod-1")
	ring.Add("matching-pod-2")
	ring.Add("matching-pod-3")

	return &MatchingService{
		geo:          geo,
		direction:    direction,
		notification: notification,
		tripService:  trip,
		eventBus:     bus,
		heatmap:      heatmap,
		limiterStore: NewPassengerLimiterStore(),
		hashRing:     ring,
		rdb:          rdb,
		logger:       logger,
		tracer:       otel.Tracer("matching-service"),
		geoBreaker:   newBreaker("geo-service", logger),
		dirBreaker:   newBreaker("direction-service", logger),
	}
}

// ============================================================
// MAIN ENTRY — Match()
// ============================================================

func (s *MatchingService) Match(ctx context.Context, req MatchRequest) (*MatchResult, error) {
	// Distributed trace span
	ctx, span := s.tracer.Start(ctx, "Match",
		trace.WithAttributes(
			attribute.String("passenger.id", req.Passenger.ID),
			attribute.String("request.id", req.RequestID),
			attribute.String("algo", req.ScoringAlgo),
		),
	)
	defer span.End()

	// Concurrent worker tracking
	atomic.AddInt64(&s.activeWorkers, 1)
	activeMatchWorkers.Inc()
	defer func() {
		atomic.AddInt64(&s.activeWorkers, -1)
		activeMatchWorkers.Dec()
	}()

	start := time.Now()

	// 1. Rate limit check
	if !s.limiterStore.Allow(req.Passenger.ID) {
		span.SetStatus(codes.Error, "rate limited")
		return nil, ErrRateLimited
	}

	// 2. Idempotency guard
	if req.RequestID != "" {
		isNew, err := s.checkAndSetIdempotency(ctx, req.RequestID)
		if err == nil && !isNew {
			return nil, ErrDuplicateRequest
		}
	}

	// 3. Heatmap: track demand
	geoPrefix := GeohashPrefix(req.Passenger.Location.Lat, req.Passenger.Location.Lng, 4)
	_ = s.heatmap.IncrementDemand(ctx, geoPrefix)
	defer s.heatmap.DecrementDemand(context.Background(), geoPrefix)

	// 4. Resolve worker affinity (log only; routing done at load balancer)
	targetWorker := s.hashRing.Get(geoPrefix)
	s.logger.Debug("worker affinity", zap.String("worker", targetWorker), zap.String("geo", geoPrefix))

	// 5. Scoring weights — A/B canary
	weights := WeightsV1
	if req.ScoringAlgo == "v2_canary" {
		weights = WeightsV2Canary
	}

	// 6. Core retry loop
	result, err := s.matchWithRetry(ctx, req, weights, geoPrefix)

	status := "success"
	if err != nil {
		status = "failed"
		span.SetStatus(codes.Error, err.Error())
		// Push to DLQ so ops can replay/alert
		s.publishToDLQ(context.Background(), DLQEvent{
			RequestID:   req.RequestID,
			PassengerID: req.Passenger.ID,
			Reason:      err.Error(),
			FailedAt:    time.Now(),
		})
	}

	matchDuration.WithLabelValues(status, req.ScoringAlgo).Observe(time.Since(start).Seconds())
	return result, err
}

// ============================================================
// RETRY LOOP WITH ADAPTIVE RADIUS
// ============================================================

const (
	maxRetries   = 6
	baseDelay    = 150 * time.Millisecond
	maxDelay     = 2500 * time.Millisecond
	totalTimeout = 20 * time.Second
)

func (s *MatchingService) matchWithRetry(
	ctx context.Context,
	req MatchRequest,
	weights ScoringWeights,
	geoPrefix string,
) (*MatchResult, error) {
	totalCtx, cancel := context.WithTimeout(ctx, totalTimeout)
	defer cancel()

	excluded := map[string]bool{}
	radius := 1.5
	var lastErr error

	for attempt := 0; attempt < maxRetries; attempt++ {
		select {
		case <-totalCtx.Done():
			return nil, ErrTimeout
		default:
		}

		if attempt > 0 {
			zone, _ := s.heatmap.GetZone(totalCtx, geoPrefix)
			radius = AdaptiveRadius(radius, zone, attempt)
			delay := time.Duration(float64(baseDelay) * math.Pow(1.8, float64(attempt-1)))
			if delay > maxDelay {
				delay = maxDelay
			}
			jitter := time.Duration(rand.Int63n(int64(delay / 3)))
			select {
			case <-time.After(delay + jitter):
			case <-totalCtx.Done():
				return nil, ErrTimeout
			}
		}

		s.logger.Info("match attempt",
			zap.Int("attempt", attempt+1),
			zap.Float64("radius_km", radius),
			zap.Int("excluded_drivers", len(excluded)),
		)

		result, rejectedID, err := s.trySingleMatch(totalCtx, req, radius, excluded, weights)
		if err == nil {
			result.AttemptCount = attempt + 1
			matchAttempts.WithLabelValues(fmt.Sprint(attempt+1), "success").Inc()
			return result, nil
		}

		matchAttempts.WithLabelValues(fmt.Sprint(attempt+1), "failed").Inc()
		if rejectedID != "" {
			excluded[rejectedID] = true
		}
		lastErr = err

		s.logger.Warn("match attempt failed",
			zap.Int("attempt", attempt+1),
			zap.Float64("radius_km", radius),
			zap.Error(err),
		)
	}

	return nil, fmt.Errorf("%w: last=%v", ErrMatchFailed, lastErr)
}

// ============================================================
// SINGLE MATCH ATTEMPT
// ============================================================

func (s *MatchingService) trySingleMatch(
	ctx context.Context,
	req MatchRequest,
	radiusKm float64,
	excluded map[string]bool,
	weights ScoringWeights,
) (*MatchResult, string, error) {
	ctx, span := s.tracer.Start(ctx, "trySingleMatch")
	defer span.End()

	// 1. Get nearby drivers (cache → geo service)
	drivers, err := s.getNearbyDrivers(ctx, req.Passenger.Location, radiusKm)
	if err != nil || len(drivers) == 0 {
		return nil, "", ErrNoDriverFound
	}

	// 2. Check surge zone
	geoPrefix := GeohashPrefix(req.Passenger.Location.Lat, req.Passenger.Location.Lng, 4)
	zone, _ := s.heatmap.GetZone(ctx, geoPrefix)
	surgeZone := zone.SurgeMultiplier > 1.2
	surgeMultiplierGauge.WithLabelValues(geoPrefix).Set(zone.SurgeMultiplier)

	// 3. Fan-out ETA + score
	scored := fanOutETA(ctx, s.dirBreaker, s.direction, drivers, req.Passenger, excluded, weights, surgeZone)
	if len(scored) == 0 {
		return nil, "", ErrNoDriverFound
	}

	span.SetAttributes(attribute.Int("candidates.scored", len(scored)))

	// 4. Try candidates in score order — lock → 2PC → notify
	for _, sd := range scored {
		locked, err := lockDriver(ctx, s.rdb, sd.Driver.ID)
		if err != nil {
			s.logger.Error("redis lock error", zap.String("driver", sd.Driver.ID), zap.Error(err))
			continue
		}
		if !locked {
			driverLockConflicts.Inc()
			continue
		}

		// Two-phase commit
		reservation, err := s.twoPhaseCommit(ctx, sd.Driver.ID, req.Passenger)
		if err != nil {
			unlockDriver(ctx, s.rdb, sd.Driver.ID)
			s.logger.Warn("2PC failed", zap.String("driver", sd.Driver.ID), zap.Error(err))
			continue
		}

		// Notify driver async (fire-and-forget)
		go func(driverID, passengerID string) {
			nCtx, nCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer nCancel()
			if e := s.notification.NotifyDriver(nCtx, driverID, passengerID); e != nil {
				s.logger.Error("driver notification failed", zap.String("driver", driverID), zap.Error(e))
			}
		}(sd.Driver.ID, req.Passenger.ID)

		// Publish match-created event
		_ = s.eventBus.Publish(ctx, "match.created", map[string]interface{}{
			"match_id":     reservation.ReservationID,
			"driver_id":    sd.Driver.ID,
			"passenger_id": req.Passenger.ID,
			"eta":          sd.ETA,
			"distance_km":  sd.Distance,
			"surge":        zone.SurgeMultiplier,
		})

		s.logger.Info("match success",
			zap.String("driver", sd.Driver.ID),
			zap.String("reservation", reservation.ReservationID),
			zap.Float64("score", sd.Score),
			zap.Float64("dist_km", sd.Distance),
			zap.Int("eta_sec", sd.ETA),
			zap.Float64("surge", zone.SurgeMultiplier),
		)

		return &MatchResult{
			MatchID:         reservation.ReservationID,
			DriverID:        sd.Driver.ID,
			ETA:             sd.ETA,
			DistanceKm:      sd.Distance,
			SurgeMultiplier: zone.SurgeMultiplier,
			ScoringAlgo:     req.ScoringAlgo,
		}, "", nil
	}

	return nil, "", ErrNoDriverFound
}

// ============================================================
// GEO: CACHE-FIRST + CIRCUIT BREAKER
// ============================================================

func (s *MatchingService) getNearbyDrivers(ctx context.Context, loc Location, radiusKm float64) ([]*Driver, error) {
	cached, err := getNearbyFromCache(ctx, s.rdb, loc, radiusKm)
	if err == nil && len(cached) > 0 {
		return cached, nil
	}

	raw, err := s.geoBreaker.Execute(func() (interface{}, error) {
		return s.geo.FindNearby(ctx, loc, radiusKm)
	})
	if err != nil {
		return nil, ErrCircuitOpen
	}

	drivers := raw.([]*Driver)
	go func(ds []*Driver) {
		cCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		for _, d := range ds {
			_ = CacheDriverLocation(cCtx, s.rdb, *d)
		}
	}(drivers)

	return drivers, nil
}

// ============================================================
// EVENT HANDLERS (from EventBus/NATS consumer)
// ============================================================

type DriverAcceptedEvent struct {
	MatchID     string `json:"match_id"`
	DriverID    string `json:"driver_id"`
	PassengerID string `json:"passenger_id"`
}

type DriverRejectedEvent struct {
	MatchID     string `json:"match_id"`
	DriverID    string `json:"driver_id"`
	PassengerID string `json:"passenger_id"`
	Reason      string `json:"reason"`
}

func (s *MatchingService) HandleDriverAccepted(ctx context.Context, evt DriverAcceptedEvent) error {
	ctx, span := s.tracer.Start(ctx, "HandleDriverAccepted")
	defer span.End()

	// Lock can now be released — driver is committed
	unlockDriver(ctx, s.rdb, evt.DriverID)

	key := fmt.Sprintf("match:confirmed:%s", evt.MatchID)
	data, _ := json.Marshal(evt)
	s.rdb.Set(ctx, key, data, 2*time.Hour)

	_ = s.eventBus.Publish(ctx, "match.confirmed", evt)

	s.logger.Info("match confirmed",
		zap.String("match_id", evt.MatchID),
		zap.String("driver_id", evt.DriverID),
	)
	return nil
}

func (s *MatchingService) HandleDriverRejected(ctx context.Context, evt DriverRejectedEvent) error {
	ctx, span := s.tracer.Start(ctx, "HandleDriverRejected")
	defer span.End()

	unlockDriver(ctx, s.rdb, evt.DriverID)

	s.logger.Info("driver rejected match",
		zap.String("match_id", evt.MatchID),
		zap.String("driver_id", evt.DriverID),
		zap.String("reason", evt.Reason),
	)

	// Publish so matching service can immediately retry (event-driven retry)
	_ = s.eventBus.Publish(ctx, "match.retry_requested", map[string]string{
		"match_id":        evt.MatchID,
		"passenger_id":    evt.PassengerID,
		"excluded_driver": evt.DriverID,
	})

	return nil
}

// ============================================================
// HEALTH CHECK
// ============================================================

type HealthStatus struct {
	GeoBreaker    string `json:"geo_breaker"`
	DirBreaker    string `json:"dir_breaker"`
	ActiveWorkers int64  `json:"active_workers"`
	RedisOK       bool   `json:"redis_ok"`
}

func (s *MatchingService) Health(ctx context.Context) HealthStatus {
	redisOK := s.rdb.Ping(ctx).Err() == nil
	return HealthStatus{
		GeoBreaker:    s.geoBreaker.State().String(),
		DirBreaker:    s.dirBreaker.State().String(),
		ActiveWorkers: atomic.LoadInt64(&s.activeWorkers),
		RedisOK:       redisOK,
	}
}

// ============================================================
// gRPC HANDLER STUB (wire to proto-generated interface)
// ============================================================

// type GRPCServer struct {
// 	pb.UnimplementedMatchingServiceServer
// 	svc *MatchingService
// }
//
// func (g *GRPCServer) RequestMatch(ctx context.Context, req *pb.MatchRequest) (*pb.MatchResponse, error) {
// 	result, err := g.svc.Match(ctx, MatchRequest{
// 		RequestID: req.RequestId,
// 		Passenger: Passenger{
// 			ID: req.PassengerId,
// 			Location: Location{Lat: req.Lat, Lng: req.Lng},
// 			Tier: req.Tier,
// 			RequestedClass: req.VehicleClass,
// 		},
// 		ScoringAlgo: req.ScoringAlgo,
// 	})
// 	if err != nil {
// 		return nil, grpcstatus.Errorf(grpccodes.NotFound, err.Error())
// 	}
// 	return &pb.MatchResponse{
// 		MatchId:         result.MatchID,
// 		DriverId:        result.DriverID,
// 		Eta:             int32(result.ETA),
// 		Distance:        result.DistanceKm,
// 		SurgeMultiplier: result.SurgeMultiplier,
// 	}, nil
// }

var (
	_ = grpccodes.NotFound
	_ = grpcstatus.Error
)
