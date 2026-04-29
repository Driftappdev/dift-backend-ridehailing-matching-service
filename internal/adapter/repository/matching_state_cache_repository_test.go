package repositoryadapter

import (
	"context"
	"testing"
	"time"

	"dift_backend_go/matching-service/internal/model"
)

type memoryCache struct {
	m map[string][]byte
}

func newMemoryCache() *memoryCache { return &memoryCache{m: map[string][]byte{}} }

func (m *memoryCache) Set(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	_ = ctx
	_ = ttl
	buf := make([]byte, len(value))
	copy(buf, value)
	m.m[key] = buf
	return nil
}

func (m *memoryCache) Get(ctx context.Context, key string) ([]byte, error) {
	_ = ctx
	if v, ok := m.m[key]; ok {
		buf := make([]byte, len(v))
		copy(buf, v)
		return buf, nil
	}
	return nil, nil
}

func (m *memoryCache) Close() error { return nil }

func TestMatchingStateCacheRepository_OrderAndCancel(t *testing.T) {
	repo := NewMatchingStateCacheRepository(newMemoryCache(), time.Minute)
	ctx := context.Background()

	req := model.OrderRequest{OrderID: "o1", UserID: "u1", CarType: "sedan"}
	if err := repo.SetOrderRequest(ctx, "o1", req); err != nil {
		t.Fatalf("SetOrderRequest error: %v", err)
	}
	got, err := repo.GetOrderRequest(ctx, "o1")
	if err != nil {
		t.Fatalf("GetOrderRequest error: %v", err)
	}
	if got.OrderID != "o1" || got.UserID != "u1" || got.CarType != "sedan" {
		t.Fatalf("unexpected stored payload: %+v", got)
	}

	if err := repo.MarkCancelled(ctx, "o1"); err != nil {
		t.Fatalf("MarkCancelled error: %v", err)
	}
	cancelled, err := repo.IsCancelled(ctx, "o1")
	if err != nil {
		t.Fatalf("IsCancelled error: %v", err)
	}
	if !cancelled {
		t.Fatal("expected cancelled=true")
	}
}
