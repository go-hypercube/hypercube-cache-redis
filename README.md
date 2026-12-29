# hypercube-cache-redis

Redis driver for [go-hypercube](https://github.com/go-hypercube/go-hypercube)'s `cache.Cache` interface, backed by [`go-redis/v9`](https://github.com/redis/go-redis).

## Install

```bash
go get github.com/go-hypercube/hypercube-cache-redis
```

## Usage

```go
import (
	"time"
	"github.com/redis/go-redis/v9"
	rediscache "github.com/go-hypercube/hypercube-cache-redis"
)

client := redis.NewClient(&redis.Options{Addr: "localhost:6379", ContextTimeoutEnabled: true, ReadTimeout: 3*time.Second, WriteTimeout: 3*time.Second})
cache := rediscache.New(client)

app := hypercube.New(cfg, db, cache)
```

## Notes

- `New(client)` returns `*rediscache.Cache`, which implements `cache.Cache`.
- Implements the full `github.com/go-hypercube/go-hypercube/cache` interface: `Get`, `Set`, `Delete`, `Has`, `Increment`, `Expire`.
- Misses map to `cache.ErrNotFound`; negative TTLs return `cache.ErrInvalidTTL`.
- `Increment` uses Redis' native `INCRBY`, which creates the key at 0 if absent — matches the interface contract exactly, no emulation needed.
- Need raw Redis data structures (hashes, lists, sets, sorted sets, pub/sub)? Bind the underlying `*redis.Client` into your app's container directly and `Resolve` it from plugins — this driver only covers the plain-cache subset.

## License

MIT

## Testing with CI services

Run ordinary tests without service variables:

```sh
go test -race -count=1 -timeout=5m -v ./...
make lint
```

The following variables configure tests only. An unset variable skips its live suite; a configured but unreachable service fails readiness. CI runs the live suites alongside the existing unit tests.

```sh
docker run --rm -d --name hc-test-redis -p 16379:6379 redis:8
# Wait for: docker exec hc-test-redis redis-cli ping
export REDIS_ADDR=127.0.0.1:16379
go test -race -count=1 -timeout=5m -v ./...
```

Live suites use unique namespaces or resource names and bounded contexts. Cleanup removes only test-owned resources; shared adapter schema tables remain. To check repeatability, run the same command with `-count=2`. Container checks require Docker-capable execution or GitHub Actions.

`Set` and `Expire` reject negative TTLs. Zero TTL removes expiration; `Expire` on a missing or expired key returns `cache.ErrNotFound`. Expiry updates are atomic backend operations.

Local CI compatibility: run `make ci-check` before pushing changes. See
[local CI checks](docs/local-ci.md) for prerequisites, full tests, and logs.

## Atomic cache locks

`store.Lock(ctx, key, ttl)` attempts immediate ownership and returns
`cache.ErrLockHeld` on contention. Names must be nonempty and TTLs at least 1ms.
Call `Renew` explicitly at safe checkpoints; stop protected work on errors.
`Release` and `Renew` require the same live owner, so expired handles cannot
modify replacements. Repeated confirmed release is harmless. Release in a defer
with a fresh bounded context, including after cancellation or panic.

Locks are separate from ordinary cache values. Include deployment scope in lock
names when sharing storage. Memory coordinates only one cache instance; shared
backends coordinate independent clients and processes. Operations start no
background goroutines and retain caller ownership of existing clients or DBs.
Expiry recovers from crashes but cannot forcibly stop code. Eviction, restart,
or failover can lose cache ownership; durable effect deduplication needs separate
transactional or idempotency safeguards. Queue delivery leases remain independent.

The physical prefix `hypercube:cache:lock:` is reserved for lock ownership;
application value operations must not write physical keys under that prefix.
Lock TTLs round upward to backend milliseconds.

Lock operations require `ContextTimeoutEnabled: true` and finite positive read and
write timeouts on the injected client; otherwise acquisition returns
`ErrLockClientConfiguration`. This lets scheduler deadlines bound stalled socket
replies. The driver validates these settings without changing options or creating
another connection pool. The caller still owns the client.
