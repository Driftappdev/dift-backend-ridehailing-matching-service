package cache

import (
	"context"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

type RedisClient struct {
	client *redis.Client
	logger *zap.Logger
}

func NewRedisClient(addr, password string, db int, logger *zap.Logger) (*RedisClient, error) {
	rdb := redis.NewClient(&redis.Options{Addr: addr, Password: password, DB: db})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	if err := rdb.Ping(ctx).Err(); err != nil {
		if logger != nil {
			logger.Error("redis ping failed", zap.String("addr", addr), zap.Error(err))
		}
		return nil, err
	}
	if logger != nil {
		logger.Info("redis connected", zap.String("addr", addr), zap.Int("db", db))
	}

	return &RedisClient{client: rdb, logger: logger}, nil
}

// Backward-compatible constructor name.
func NewRedisCache(addr, password string, db int, logger *zap.Logger) (*RedisClient, error) {
	return NewRedisClient(addr, password, db, logger)
}

func (r *RedisClient) Set(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := r.client.Set(ctx, key, value, ttl).Err(); err != nil {
		if r.logger != nil {
			r.logger.Error("redis set failed", zap.String("key", key), zap.Error(err))
		}
		return err
	}
	return nil
}

func (r *RedisClient) Get(ctx context.Context, key string) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	val, err := r.client.Get(ctx, key).Bytes()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return nil, nil
		}
		if r.logger != nil {
			r.logger.Error("redis get failed", zap.String("key", key), zap.Error(err))
		}
		return nil, err
	}
	return val, nil
}

func (r *RedisClient) Close() error {
	if r.client == nil {
		return nil
	}
	return r.client.Close()
}

func (r *RedisClient) Raw() *redis.Client {
	return r.client
}
