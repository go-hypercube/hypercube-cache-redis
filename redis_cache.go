package rediscache

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/go-hypercube/go-hypercube/cache"
	"github.com/redis/go-redis/v9"
)

// Cache implements cache.Cache using a caller-owned Redis client.
// Construct it with New. It is safe for concurrent use.
type Cache struct {
	client *redis.Client
}

var _ cache.Cache = (*Cache)(nil)

// New wraps a Redis client. The caller owns the client's lifecycle. Lock requires
// ContextTimeoutEnabled and finite positive read/write timeouts on that client.
func New(client *redis.Client) *Cache {
	return &Cache{client: client}
}

func (c *Cache) Get(ctx context.Context, key string) (string, error) {
	value, err := c.client.Get(ctx, key).Result()
	if errors.Is(err, redis.Nil) {
		return "", cache.ErrNotFound
	}
	return value, err
}

func (c *Cache) Set(ctx context.Context, key string, value string, ttl time.Duration) error {
	if ttl < 0 {
		return cache.ErrInvalidTTL
	}
	return c.client.Set(ctx, key, value, ttl).Err()
}

func (c *Cache) Delete(ctx context.Context, key string) error {
	return c.client.Del(ctx, key).Err()
}

func (c *Cache) Has(ctx context.Context, key string) (bool, error) {
	n, err := c.client.Exists(ctx, key).Result()
	return n > 0, err
}

func (c *Cache) Increment(ctx context.Context, key string, delta int64) (int64, error) {
	return c.client.IncrBy(ctx, key, delta).Result()
}

func (c *Cache) Expire(ctx context.Context, key string, ttl time.Duration) error {
	if ttl < 0 {
		return cache.ErrInvalidTTL
	}
	// Check existence and update the TTL atomically; PERSIST alone returns zero
	// for both missing keys and keys that already have no expiry.
	millis := int64(ttl / time.Millisecond)
	if ttl%time.Millisecond > 0 {
		millis++
	}
	n, err := expireScript.Run(ctx, c.client, []string{key}, strconv.FormatInt(millis, 10)).Int64()
	if err != nil {
		return err
	}
	if n == 0 {
		return cache.ErrNotFound
	}
	return nil
}

// expireScript preserves the cache contract in a single backend operation.
var expireScript = redis.NewScript(`
if redis.call('EXISTS', KEYS[1]) == 0 then return 0 end
if ARGV[1] == '0' then
    redis.call('PERSIST', KEYS[1])
else
    redis.call('PEXPIRE', KEYS[1], ARGV[1])
end
return 1
`)
