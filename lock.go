package rediscache

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/go-hypercube/go-hypercube/cache"
	"github.com/redis/go-redis/v9"
)

// lockPrefix reserves ownership storage separately from ordinary logical keys.
const lockPrefix = "hypercube:cache:lock:"

// redisLock serializes ownership-checked operations for one acquisition.
type redisLock struct {
	// mu prevents renewal after confirmed release.
	mu sync.Mutex
	// store wraps the caller-owned client.
	store *Cache
	// key is the physical lock key.
	key string
	// owner is unique for each acquisition.
	owner string
	// released records a confirmed release.
	released bool
}

// Lock attempts immediate expiring ownership without creating a client or goroutine.
func (c *Cache) Lock(ctx context.Context, key string, ttl time.Duration) (cache.Lock, error) {
	if key == "" {
		return nil, cache.ErrInvalidLockKey
	}
	if ttl < time.Millisecond {
		return nil, cache.ErrInvalidLockTTL
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	l := &redisLock{store: c, key: lockPrefix + key, owner: rand.Text()}
	err := c.client.Do(ctx, "SET", l.key, l.owner, "NX", "PX", lockMillis(ttl)).Err()
	if errors.Is(err, redis.Nil) {
		return nil, cache.ErrLockHeld
	}
	if err != nil {
		return nil, fmt.Errorf("redis cache: acquire lock: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return l, nil
}

// lockMillis rounds up without overflowing maximum time.Duration.
func lockMillis(ttl time.Duration) int64 {
	ms := int64(ttl / time.Millisecond)
	if ttl%time.Millisecond != 0 {
		ms++
	}
	return ms
}

// renewLockScript changes TTL only while the same acquisition is live.
var renewLockScript = redis.NewScript(`
if redis.call('GET',KEYS[1]) ~= ARGV[1] or redis.call('PTTL',KEYS[1]) <= 0 then return 0 end
return redis.call('PEXPIRE',KEYS[1],ARGV[2])
`)

// releaseLockScript deletes only the same live acquisition.
var releaseLockScript = redis.NewScript(`
if redis.call('GET',KEYS[1]) ~= ARGV[1] or redis.call('PTTL',KEYS[1]) <= 0 then return 0 end
return redis.call('DEL',KEYS[1])
`)

// Renew resets the live owner's expiry from backend execution time.
func (l *redisLock) Renew(ctx context.Context, ttl time.Duration) error {
	if ttl < time.Millisecond {
		return cache.ErrInvalidLockTTL
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.released {
		return cache.ErrLockLost
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	n, err := renewLockScript.Run(ctx, l.store.client, []string{l.key}, l.owner, strconv.FormatInt(lockMillis(ttl), 10)).Int64()
	if err != nil {
		return fmt.Errorf("redis cache: renew lock: %w", err)
	}
	if n == 0 {
		return cache.ErrLockLost
	}
	return nil
}

// Release removes the same live owner and remembers only confirmed success.
func (l *redisLock) Release(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.released {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	n, err := releaseLockScript.Run(ctx, l.store.client, []string{l.key}, l.owner).Int64()
	if err != nil {
		return fmt.Errorf("redis cache: release lock: %w", err)
	}
	if n == 0 {
		return cache.ErrLockLost
	}
	l.released = true
	return nil
}
