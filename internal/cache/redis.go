package cache

import (
	"context"
	"encoding/json"
	"time"

	"github.com/redis/go-redis/v9"
)

type Cache struct {
	client *redis.Client
}

func New(addr string) *Cache {
	return &Cache{
		client: redis.NewClient(&redis.Options{
			Addr:         addr,
			DialTimeout:  2 * time.Second,
			ReadTimeout:  1 * time.Second,
			WriteTimeout: 1 * time.Second,
		}),
	}
}

func (c *Cache) Ping(ctx context.Context) error {
	return c.client.Ping(ctx).Err()
}

// PushMetric сохраняет метрику в список (последние 1000)
func (c *Cache) PushMetric(ctx context.Context, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	pipe := c.client.TxPipeline()
	pipe.LPush(ctx, "metrics:recent", b)
	pipe.LTrim(ctx, "metrics:recent", 0, 999)
	_, err = pipe.Exec(ctx)
	return err
}

func (c *Cache) IncrAnomaly(ctx context.Context) {
	c.client.Incr(ctx, "metrics:anomalies")
}

func (c *Cache) Recent(ctx context.Context, n int64) ([]string, error) {
	return c.client.LRange(ctx, "metrics:recent", 0, n-1).Result()
}
