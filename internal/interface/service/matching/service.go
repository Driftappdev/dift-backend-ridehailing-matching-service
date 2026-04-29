package matching

import "context"
import "dift_backend_go/matching-service/internal/model"

type MatchingService interface {
	HandleOrderRequest(ctx context.Context, input model.OrderRequest) error
	HandlePassengerCancel(ctx context.Context, input model.PassengerCancel) error
}

// Backward compatibility alias.
type Service = MatchingService
