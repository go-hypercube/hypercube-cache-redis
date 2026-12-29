package rediscache

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/go-hypercube/go-hypercube/cache"
	"github.com/go-hypercube/go-hypercube/cache/cachetest"
	"github.com/redis/go-redis/v9"
)

// lockCache creates a caller-owned independent test client.
func lockCache(t *testing.T, server *miniredis.Miniredis) *Cache {
	t.Helper()
	client := redis.NewClient(&redis.Options{Addr: server.Addr(), ContextTimeoutEnabled: true})
	t.Cleanup(func() {
		if err := client.Close(); err != nil && !errors.Is(err, redis.ErrClosed) {
			t.Error(err)
		}
	})
	return New(client)
}

// TestCacheLocks applies conformance through independent backend clients.
func TestCacheLocks(t *testing.T) {
	cachetest.RunLocks(t, func(t *testing.T) cachetest.LockFixture {
		t.Helper()
		s := miniredis.RunT(t)
		first := lockCache(t, s)
		second := lockCache(t, s)
		return cachetest.LockFixture{First: first, Second: second, Expire: func(key string) { s.SetTTL(lockPrefix+key, 0); s.Del(lockPrefix + key) }, CheckValueIsolation: func(key string) {
			for _, err := range []error{first.Set(t.Context(), key, "value", time.Hour), first.Expire(t.Context(), key, time.Millisecond), first.Delete(t.Context(), key)} {
				if err != nil {
					t.Fatal(err)
				}
			}
		}}
	})
}

// TestLockTTL checks upward rounding, renewed TTL and expired ownership.
func TestLockTTL(t *testing.T) {
	s := miniredis.RunT(t)
	c := lockCache(t, s)
	l, err := c.Lock(t.Context(), "key", time.Millisecond+1)
	if err != nil {
		t.Fatal(err)
	}
	if got := s.TTL(lockPrefix + "key"); got != 2*time.Millisecond {
		t.Fatalf("TTL = %v", got)
	}
	if err := l.Renew(t.Context(), time.Second+1); err != nil {
		t.Fatal(err)
	}
	if got := s.TTL(lockPrefix + "key"); got != 1001*time.Millisecond {
		t.Fatalf("renewed TTL = %v", got)
	}
	s.FastForward(1001 * time.Millisecond)
	if err := l.Renew(t.Context(), time.Second); !errors.Is(err, cache.ErrLockLost) {
		t.Fatalf("renew expired = %v", err)
	}
}

// TestLockBackendErrors keeps transport failures distinguishable from contention.
func TestLockBackendErrors(t *testing.T) {
	s := miniredis.RunT(t)
	c := lockCache(t, s)
	l, err := c.Lock(t.Context(), "key", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.client.Close(); err != nil {
		t.Fatal(err)
	}
	h, err := c.Lock(t.Context(), "other", time.Minute)
	if h != nil || !errors.Is(err, redis.ErrClosed) {
		t.Fatalf("closed acquisition = %v, %v", h, err)
	}
	if err := l.Release(t.Context()); !errors.Is(err, redis.ErrClosed) {
		t.Fatalf("closed release = %v", err)
	}
	if err := l.Renew(t.Context(), time.Minute); !errors.Is(err, redis.ErrClosed) {
		t.Fatalf("closed renew = %v", err)
	}
}

// TestLockClientOwnership proves lock cleanup leaves the injected client usable.
func TestLockClientOwnership(t *testing.T) {
	c := lockCache(t, miniredis.RunT(t))
	l, err := c.Lock(t.Context(), "key", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Release(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := l.Release(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := l.Renew(t.Context(), time.Minute); !errors.Is(err, cache.ErrLockLost) {
		t.Fatalf("renew after release = %v", err)
	}
	if err := c.client.Ping(t.Context()).Err(); err != nil {
		t.Fatal(err)
	}
}

// blockingLockHook holds the first renewal before backend I/O.
type blockingLockHook struct {
	// entered acknowledges a blocked owner operation.
	entered chan struct{}
	// proceed releases that operation.
	proceed chan struct{}
	// once blocks only the first Lua request.
	once sync.Once
}

// DialHook leaves connection ownership with the injected client.
func (h *blockingLockHook) DialHook(next redis.DialHook) redis.DialHook { return next }

// ProcessPipelineHook leaves unrelated pipelines unchanged.
func (h *blockingLockHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

// ProcessHook blocks the first renewal while its handle is serialized.
func (h *blockingLockHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if cmd.Name() == "evalsha" {
			h.once.Do(func() { close(h.entered); <-h.proceed })
		}
		return next(ctx, cmd)
	}
}

// TestLockCanceledHandleWait returns on cancellation before another operation ends.
func TestLockCanceledHandleWait(t *testing.T) {
	c := lockCache(t, miniredis.RunT(t))
	l, err := c.Lock(t.Context(), "key", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	hook := &blockingLockHook{entered: make(chan struct{}), proceed: make(chan struct{})}
	c.client.AddHook(hook)
	var wg sync.WaitGroup
	first := make(chan error, 1)
	wg.Go(func() { first <- l.Renew(t.Context(), time.Minute) })
	defer func() { close(hook.proceed); wg.Wait() }()
	<-hook.entered
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	second := make(chan error, 1)
	wg.Go(func() { second <- l.Release(ctx) })
	select {
	case err := <-second:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("canceled release waited behind renewal")
	}
}

// TestLockClientConfiguration rejects clients that cannot honor socket deadlines.
func TestLockClientConfiguration(t *testing.T) {
	s := miniredis.RunT(t)
	for _, options := range []*redis.Options{{Addr: s.Addr()}, {Addr: s.Addr(), ContextTimeoutEnabled: true, ReadTimeout: -1}, {Addr: s.Addr(), ContextTimeoutEnabled: true, WriteTimeout: -1}} {
		client := redis.NewClient(options)
		defer func() { _ = client.Close() }()
		l, err := New(client).Lock(t.Context(), "key", time.Minute)
		if l != nil || err == nil {
			t.Fatalf("unsafe client: %v, %v", l, err)
		}
	}
}

// stalledWriteConn acknowledges writes without sending them when stalled. Reads
// still use the real socket, exercising go-redis's context-derived deadlines.
type stalledWriteConn struct {
	// Conn is the client-owned network connection.
	net.Conn
	// stalled controls whether the backend receives new commands.
	stalled *atomic.Bool
}

// Write leaves a command awaiting a reply when the fixture is stalled.
func (c stalledWriteConn) Write(data []byte) (int, error) {
	if c.stalled.Load() {
		return len(data), nil
	}
	return c.Conn.Write(data)
}

// TestLockStalledReply bounds acquisition, renewal and release socket waits.
func TestLockStalledReply(t *testing.T) {
	for _, operation := range []string{"acquire", "renew", "release"} {
		t.Run(operation, func(t *testing.T) {
			s := miniredis.RunT(t)
			var stalled atomic.Bool
			client := redis.NewClient(&redis.Options{Addr: s.Addr(), ContextTimeoutEnabled: true, ReadTimeout: 2 * time.Second, WriteTimeout: 2 * time.Second, MaxRetries: -1, Dialer: func(ctx context.Context, network, address string) (net.Conn, error) {
				conn, err := (&net.Dialer{}).DialContext(ctx, network, address)
				if err != nil {
					return nil, err
				}
				return stalledWriteConn{Conn: conn, stalled: &stalled}, nil
			}})
			defer func() { _ = client.Close() }()
			if err := client.Ping(t.Context()).Err(); err != nil {
				t.Fatal(err)
			}
			c := New(client)
			l, err := c.Lock(t.Context(), "key", time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			stalled.Store(true)
			ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
			defer cancel()
			done := make(chan error, 1)
			var wg sync.WaitGroup
			wg.Go(func() {
				switch operation {
				case "acquire":
					h, err := c.Lock(ctx, "other", time.Minute)
					if h != nil {
						done <- errors.New("uncertain acquisition returned a handle")
						return
					}
					done <- err
				case "renew":
					done <- l.Renew(ctx, time.Minute)
				default:
					done <- l.Release(ctx)
				}
			})
			defer wg.Wait()
			select {
			case err := <-done:
				if err == nil {
					t.Fatal("stalled operation succeeded")
				}
			case <-time.After(time.Second):
				t.Fatal("socket wait exceeded context deadline")
			}
		})
	}
}
