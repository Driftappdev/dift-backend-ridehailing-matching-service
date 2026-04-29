package repositoryadapter

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"time"

	cacheport "dift_backend_go/matching-service/internal/interface/cache"
	repositoryport "dift_backend_go/matching-service/internal/interface/repository"
	eventmapper "dift_backend_go/matching-service/internal/mapper/event"
	"dift_backend_go/matching-service/internal/model"
	pb_notification "dift_backend_go/matching-service/proto/pb/notification"

	"google.golang.org/protobuf/proto"
)

type cacheEnvelope struct {
	Version int64  `json:"version"`
	Payload string `json:"payload"`
}

type MatchingStateCacheRepository struct {
	cache cacheport.Client
	ttl   time.Duration
}

var _ repositoryport.MatchingStateRepository = (*MatchingStateCacheRepository)(nil)

func NewMatchingStateCacheRepository(cacheClient cacheport.Client, ttl time.Duration) *MatchingStateCacheRepository {
	return &MatchingStateCacheRepository{cache: cacheClient, ttl: ttl}
}

func (r *MatchingStateCacheRepository) SetOrderRequest(ctx context.Context, orderID string, req model.OrderRequest) error {
	if orderID == "" {
		return fmt.Errorf("orderID is required")
	}
	raw, err := json.Marshal(req)
	if err != nil {
		return err
	}
	return r.cache.Set(ctx, orderRequestKey(orderID), raw, r.ttl)
}

func (r *MatchingStateCacheRepository) GetOrderRequest(ctx context.Context, orderID string) (model.OrderRequest, error) {
	raw, err := r.cache.Get(ctx, orderRequestKey(orderID))
	if err != nil || len(raw) == 0 {
		return model.OrderRequest{}, err
	}
	var req model.OrderRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return model.OrderRequest{}, err
	}
	return req, nil
}

func (r *MatchingStateCacheRepository) SetMatchPayload(ctx context.Context, orderID string, payload model.NotificationEvent) (int64, error) {
	env, err := r.getMatchEnvelope(ctx, orderID)
	if err != nil {
		return 0, err
	}
	pbPayload := eventmapper.NotificationPBFromModel(payload)
	payloadProto, err := proto.Marshal(pbPayload)
	if err != nil {
		return 0, err
	}
	env.Version++
	env.Payload = base64.StdEncoding.EncodeToString(payloadProto)
	out, err := json.Marshal(env)
	if err != nil {
		return 0, err
	}
	if err := r.cache.Set(ctx, matchResultKey(orderID), out, r.ttl); err != nil {
		return 0, err
	}
	return env.Version, nil
}

func (r *MatchingStateCacheRepository) GetMatchPayload(ctx context.Context, orderID string) (model.NotificationEvent, int64, error) {
	env, err := r.getMatchEnvelope(ctx, orderID)
	if err != nil {
		return model.NotificationEvent{}, 0, err
	}
	if env.Payload == "" {
		return model.NotificationEvent{}, env.Version, nil
	}
	b, err := base64.StdEncoding.DecodeString(env.Payload)
	if err != nil {
		return model.NotificationEvent{}, env.Version, err
	}
	var pbPayload pb_notification.NotificationEvent
	if err := proto.Unmarshal(b, &pbPayload); err != nil {
		return model.NotificationEvent{}, env.Version, err
	}
	return eventmapper.NotificationModelFromPB(&pbPayload), env.Version, nil
}

func (r *MatchingStateCacheRepository) GetRejectedDrivers(ctx context.Context, orderID string) (map[string]struct{}, error) {
	rejected := map[string]struct{}{}
	raw, err := r.cache.Get(ctx, rejectedDriversKey(orderID))
	if err != nil || len(raw) == 0 {
		return rejected, err
	}
	var list []string
	if err := json.Unmarshal(raw, &list); err != nil {
		return rejected, err
	}
	for _, id := range list {
		rejected[id] = struct{}{}
	}
	return rejected, nil
}

func (r *MatchingStateCacheRepository) AddRejectedDriver(ctx context.Context, orderID, driverID string) error {
	if orderID == "" || driverID == "" {
		return nil
	}
	set, _ := r.GetRejectedDrivers(ctx, orderID)
	set[driverID] = struct{}{}
	out := make([]string, 0, len(set))
	for id := range set {
		out = append(out, id)
	}
	b, err := json.Marshal(out)
	if err != nil {
		return err
	}
	return r.cache.Set(ctx, rejectedDriversKey(orderID), b, r.ttl)
}

func (r *MatchingStateCacheRepository) MarkCancelled(ctx context.Context, orderID string) error {
	return r.cache.Set(ctx, cancellationStateKey(orderID), []byte("1"), r.ttl)
}

func (r *MatchingStateCacheRepository) IsCancelled(ctx context.Context, orderID string) (bool, error) {
	v, err := r.cache.Get(ctx, cancellationStateKey(orderID))
	if err != nil {
		return false, err
	}
	return len(v) > 0, nil
}

func (r *MatchingStateCacheRepository) getMatchEnvelope(ctx context.Context, orderID string) (cacheEnvelope, error) {
	var env cacheEnvelope
	raw, err := r.cache.Get(ctx, matchResultKey(orderID))
	if err != nil || raw == nil {
		return cacheEnvelope{Version: 0, Payload: ""}, nil
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return cacheEnvelope{Version: 0, Payload: ""}, nil
	}
	return env, nil
}

func orderRequestKey(orderID string) string    { return fmt.Sprintf("%s:order", orderID) }
func matchResultKey(orderID string) string     { return fmt.Sprintf("%s:match", orderID) }
func rejectedDriversKey(orderID string) string { return fmt.Sprintf("%s:rejected", orderID) }
func cancellationStateKey(orderID string) string {
	return fmt.Sprintf("%s:cancelled", orderID)
}
