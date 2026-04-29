package cacheadapter

import (
	"context"
	"time"

	cacheport "dift_backend_go/matching-service/internal/interface/cache"
)

type RedisCacheAdapter struct {
	client cacheport.Backend
}

var _ cacheport.Client = (*RedisCacheAdapter)(nil)

func NewRedisCacheAdapter(client cacheport.Backend) *RedisCacheAdapter {
	return &RedisCacheAdapter{client: client}
}

func (a *RedisCacheAdapter) Set(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	return a.client.Set(ctx, key, value, ttl)
}

func (a *RedisCacheAdapter) Get(ctx context.Context, key string) ([]byte, error) {
	return a.client.Get(ctx, key)
}

func (a *RedisCacheAdapter) Close() error {
	return a.client.Close()
}
