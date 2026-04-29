package repositoryport

import "context"
import "dift_backend_go/matching-service/internal/model"

type MatchingStateRepository interface {
	SetOrderRequest(ctx context.Context, orderID string, req model.OrderRequest) error
	GetOrderRequest(ctx context.Context, orderID string) (model.OrderRequest, error)
	SetMatchPayload(ctx context.Context, orderID string, payload model.NotificationEvent) (int64, error)
	GetMatchPayload(ctx context.Context, orderID string) (model.NotificationEvent, int64, error)
	GetRejectedDrivers(ctx context.Context, orderID string) (map[string]struct{}, error)
	AddRejectedDriver(ctx context.Context, orderID, driverID string) error
	MarkCancelled(ctx context.Context, orderID string) error
	IsCancelled(ctx context.Context, orderID string) (bool, error)
}
