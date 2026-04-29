package service

import (
	"math"

	"dift_backend_go/matching-service/internal/model"

	"go.uber.org/zap"
)

// DriverSelectorInterface defines driver selection operations
type DriverSelectorInterface interface {
	// SelectDriver เลือกคนขับที่เหมาะสมที่สุดจาก candidate list
	SelectDriver(drivers []model.Driver, lat float64, lng float64) model.Driver
}

// SelectionCriteria holds configuration for the selection logic.
type SelectionCriteria struct {
	MaxDistanceKm float64 // ระยะทางสูงสุดที่คนขับยอมรับได้จากจุด Origin ของผู้โดยสาร
	// เพิ่ม field อื่น ๆ ได้ เช่น MinRating, PreferredVehicleType, LoadBalancing
}

// DriverSelector implements the matching selection logic.
type DriverSelector struct {
	logger   *zap.Logger
	criteria SelectionCriteria
}

// NewDriverSelector constructor.
func NewDriverSelector(logger *zap.Logger, criteria SelectionCriteria) DriverSelectorInterface {
	if logger == nil {
		panic("logger cannot be nil")
	}
	return &DriverSelector{
		logger:   logger,
		criteria: criteria,
	}
}

// SelectDriver: เลือกคนขับที่อยู่ใกล้ที่สุดและตรงตาม criteria
func (ds *DriverSelector) SelectDriver(drivers []model.Driver, lat float64, lng float64) model.Driver {
	var best model.Driver
	minDist := math.Inf(1) // เริ่มจากค่าระยะทางมากที่สุด
	filteredCount := 0

	for _, d := range drivers {
		dist := ds.calculateDistanceKm(lat, lng, d.CurrentLocation.Lat, d.CurrentLocation.Lng)

		// กรองระยะทางเกิน MaxDistanceKm (ถ้ามีการตั้งค่า)
		if ds.criteria.MaxDistanceKm > 0 && dist > ds.criteria.MaxDistanceKm {
			filteredCount++
			ds.logger.Debug("Filtering driver: Too far",
				zap.String("driverID", d.DriverID),
				zap.Float64("distanceKm", dist),
			)
			continue
		}

		// เลือกคนขับที่ใกล้ที่สุด
		if dist < minDist {
			minDist = dist
			best = d
		}
	}

	if best.DriverID != "" {
		ds.logger.Info("Driver selected successfully",
			zap.String("driverID", best.DriverID),
			zap.Float64("distanceKm", minDist),
			zap.Int("candidatesConsidered", len(drivers)-filteredCount),
			zap.Int("candidatesFiltered", filteredCount),
		)
	} else {
		ds.logger.Warn("No driver met distance criteria",
			zap.Int("totalCandidates", len(drivers)),
			zap.Int("filteredOut", filteredCount),
		)
	}

	return best
}

// calculateDistanceKm คำนวณระยะทางโดยประมาณ (Haversine)
func (ds *DriverSelector) calculateDistanceKm(lat1, lng1, lat2, lng2 float64) float64 {
	const earthRadiusKm = 6371.0

	lat1Rad := lat1 * math.Pi / 180
	lat2Rad := lat2 * math.Pi / 180
	dLat := (lat2 - lat1) * math.Pi / 180
	dLng := (lng2 - lng1) * math.Pi / 180

	a := math.Sin(dLat/2)*math.Sin(dLat/2) +
		math.Cos(lat1Rad)*math.Cos(lat2Rad)*math.Sin(dLng/2)*math.Sin(dLng/2)
	c := 2 * math.Atan2(math.Sqrt(a), math.Sqrt(1-a))

	return earthRadiusKm * c
}
