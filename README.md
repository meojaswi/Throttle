# Throttle

Distributed rate limiter for Go with two algorithms — token bucket and
sliding window counter — each Redis-backed (shared across instances) with an
in-memory fallback, plus net/http middleware.

## Algorithms

| | Token bucket (`Rule`) | Sliding window counter (`WindowRule`) |
|---|---|---|
| Limit means | Steady rate + allowed burst | Approximate cap per rolling window (no instant boundary burst) |
| Bursts | Yes, up to `Burst` | No |
| Good for | General API traffic | OTP/login, plan quotas ("1000/hour") |
| State per key | tokens, last timestamp | prev count, curr count, window index |
| Redis | `NewRedis` | `NewRedisWindow` |
| Memory | `NewMemory` | `NewMemoryWindow` |

The sliding window counter keeps only two counters per key and estimates the
rolling count as `prev × (unelapsed fraction of prev window) + curr`. This
fixes the fixed-window boundary bug (Limit requests at 0:59 + Limit more at
1:01) without storing every timestamp. Both implement the same `Limiter`
interface, so the middleware and `Fallback` work unchanged with either.

```
request ─► middleware ─► KeyFunc (IP / API key) ─► Fallback
                                                   ├─ Redis (Lua, atomic)   ← normal path
                                                   └─ Memory (per-instance) ← Redis down
           ◄─ 200 + RateLimit-* headers  |  429 + Retry-After
```

## Run

```bash
docker run -d -p 6379:6379 redis:7
go mod tidy
go test -race ./...
go run ./cmd/server
for i in $(seq 1 15); do curl -s -o /dev/null -w "%{http_code} " localhost:8080/api/hello; done
for i in $(seq 1 5);  do curl -s -o /dev/null -w "%{http_code} " -X POST localhost:8080/api/otp; done   # 200 200 200 429 429
```

## Use in your service

```go
rule := limiter.Rule{Rate: 5, Burst: 10}           // 5 req/s, bursts of 10
redisLim, _ := limiter.NewRedis(rdb, rule, "rl:api:")
localLim, _ := limiter.NewMemory(rule)
lim := &limiter.Fallback{Primary: redisLim, Secondary: localLim}

mw := middleware.RateLimit(middleware.Options{
    Limiter: lim, KeyFunc: middleware.KeyByIP, FailOpen: true,
})
mux.Handle("/api/", mw(apiHandler))
```

Per-window quota with the sliding window (fail closed for sensitive endpoints):

```go
otpRule := limiter.WindowRule{Limit: 3, Window: time.Minute}  // 3 per rolling minute
otpRedis, _ := limiter.NewRedisWindow(rdb, otpRule, "rl:otp:")
otpLocal, _ := limiter.NewMemoryWindow(otpRule)

otpMW := middleware.RateLimit(middleware.Options{
    Limiter:  &limiter.Fallback{Primary: otpRedis, Secondary: otpLocal},
    KeyFunc:  middleware.KeyByIP,
    FailOpen: false,
})
mux.Handle("POST /api/otp", otpMW(otpHandler))
```

Use a different key prefix for each limiter; the two algorithms store
different fields under their keys.

### Metrics hook

`Options.Observe` is called once per limited request with the outcome
(`"allowed"`, `"limited"` or `"error"`) and how long the limiter call took.
The middleware has no metrics dependency; plug in whatever you use:

```go
mw := middleware.RateLimit(middleware.Options{
    Limiter: lim, KeyFunc: middleware.KeyByIP,
    Observe: func(outcome string, d time.Duration) {
        requests.WithLabelValues("/api", outcome).Inc()
        latency.WithLabelValues("/api").Observe(d.Seconds())
    },
})
```

Keep the client key out of metric labels: one series per IP grows without
bound. `cmd/server` shows the full Prometheus wiring, including a counter fed
by `Fallback.OnError`.

### Demo server configuration

`cmd/server` serves Prometheus metrics at `GET /metrics` and reads:

| Variable | Default | Meaning |
|---|---|---|
| `REDIS_ADDR` | `localhost:6379` | Redis address |
| `PORT` | `8080` | Listen port |
| `RATE` | `5` | `/api/hello` tokens per second |
| `BURST` | `10` | `/api/hello` bucket size |
| `TRUSTED_PROXIES` | unset | Comma separated CIDRs. When set, clients are keyed with `KeyByTrustedProxyIP`; otherwise `KeyByIP` |

A value that cannot be parsed stops the server at startup.

## Observability and load tests

One command starts Redis, three server instances behind nginx, Prometheus,
Loki, Alloy (ships container logs to Loki) and Grafana:

```bash
docker compose up -d --build
```

| What | Where |
|---|---|
| Grafana dashboard (no login) | http://localhost:3000 |
| Prometheus | http://localhost:9090 |
| The API, through nginx | http://localhost:8088/api/hello |

The dashboard shows request rate by outcome, allowed rate against the
configured limit, limiter latency (p50, p99), fallback trips and the server
logs. This stack is for local use only: Grafana allows anonymous admin, so
all ports are bound to 127.0.0.1.

```
k6 ──► nginx ──► throttle ×3 ──► Redis
                  │       │
             /metrics   JSON logs
                  │       │
             Prometheus  Alloy ──► Loki
                   └──► Grafana ◄──┘
```

### Load scenarios

The servers in the stack run with `RATE=100 BURST=100`. k6 runs inside the
compose network and picks the client key by setting `X-Forwarded-For`.

```bash
docker compose run --rm -e SCENARIO=accuracy   k6   # one key, 5x the limit, 60s
docker compose run --rm -e SCENARIO=overhead   k6   # limited route vs /healthz
docker compose run --rm -e SCENARIO=throughput k6   # 100 virtual users, a new key per request
sh deploy/k6/resilience.sh                          # one key, Redis stopped at 20s, restarted at 40s
sh deploy/k6/failover.sh                            # time to switch to memory when Redis crashes
sh deploy/k6/failover.sh hang                       # the same when Redis freezes
```

### Results

**About 13,000 req/s across 3 instances, 0.4 ms median (2.2 ms p99) added by the
limiter, and a switch to memory within about 110 ms of Redis failing, with no
failed requests.**

Local load test results, not production traffic. Accuracy and resilience were
measured on 2026-11-14, the rest on 2026-12-14, on one laptop that ran
everything, including the load generator: Intel Core
i5-12450H (12 threads), 16 GB RAM, Windows 11, Docker Desktop with 12 CPUs
and 8 GB. Three instances, one Redis 7.4, limit 100 req/s with burst 100.

| Claim | Result | Conditions |
|---|---|---|
| Accuracy | 6,099 requests allowed against 6,100 expected: 0.02% under the limit | One key, 500 req/s offered for 60s across 3 instances |
| Overhead | Limiter call p50 0.40 ms, p99 2.2 ms, 97% of calls under 1 ms. End to end, the limited route was 0.45 ms slower at p50 and 1.4 ms slower at p99 than `/healthz` (1.31 vs 0.86 ms, 4.01 vs 2.58 ms) | 1,000 req/s per route for 30s, every request allowed. Median of 3 runs; the call p99 is interpolated from histogram buckets |
| Resilience | 0 server errors in 30,001 requests while Redis was stopped for 20s and restarted. Requests were served from Redis again after the restart | One key, 500 req/s offered for 60s |
| Throughput | 12,998 req/s sustained (runs: 12,679 to 13,175), 0% rejected, p50 6.2 ms, p99 29 ms | 100 virtual users for 30s, a new key per request. Median of 3 runs |
| Failover | Each instance gave its first answer from memory 51 to 59 ms after Redis failed, and its last request waiting on Redis finished within 109 ms. 0 errors in 160,002 requests | 1,000 req/s. Redis killed 5 times (`SIGKILL`) and frozen 5 times (`SIGSTOP`), timed on each of 3 instances |

Three things these runs show that you should know about:

- **Failover time is the timeout.** Requests that reach a dead Redis wait out
  the middleware's 50 ms `Timeout` before memory answers. At this load that
  was 16 to 20 requests per instance. A lower `Timeout` switches faster but
  trips more easily on a slow Redis. The wait repeats after each cooldown
  while Redis stays down.
- **The limit multiplies during an outage.** With Redis down, each instance
  enforces the limit on its own: the allowed rate went from 100 req/s to
  300 req/s (3 instances), then back to 100 req/s after recovery.
- **The breaker trips more often than once per cooldown.** Each instance
  recorded about 70 fallback trips in the 20s outage, not the 10 that one
  trip per 2s cooldown would give. When the cooldown ends, every request in
  flight tries Redis and each failure counts as a trip.

Throughput mostly measures this laptop: k6, nginx, Redis and the three
servers shared the same 12 threads. At that load the machine is saturated and
the limiter call itself slows to p50 3.4 ms, p99 19 ms.

## Why it's production-grade

| Concern | How it's handled |
|---|---|
| Race between instances | Whole read-refill-write runs in one Lua script → Redis executes it atomically |
| Clock skew between servers | Script uses Redis `TIME`, not the app's clock |
| Memory growth | Redis keys get `PEXPIRE`; in-memory buckets evicted by a janitor |
| Lock contention (in-memory) | 64 sharded mutexes instead of one global lock |
| Redis outage | `Fallback` switches to a local limiter; circuit breaker skips Redis for `Cooldown` so requests don't each eat a timeout |
| Slow Redis | Per-call context timeout (default 50ms) + client read/write timeouts |
| IP spoofing via `X-Forwarded-For` | `KeyByIP` ignores it; `KeyByTrustedProxyIP` only trusts it from your own LB CIDRs |
| Client feedback | `RateLimit-Limit`, `RateLimit-Remaining`, `RateLimit-Reset`, `Retry-After` |
| Weighted endpoints | `Options.Cost` — e.g. a search costs 5 tokens, a GET costs 1 |
| Fail-open vs fail-closed | Configurable per route (login/OTP → fail closed) |

## Next steps for real deployment

- Divide the local fallback limit by the instance count, so a Redis outage does not multiply the limit.
- Give `Fallback` a half-open state, so one probe request tests Redis after the cooldown instead of every request in flight.
- Different rules per route/plan: create one `Redis` limiter per rule with its own prefix (`rl:free:`, `rl:pro:`).
- Redis Cluster: pass a `*redis.ClusterClient`; each bucket is a single key so no cross-slot issues.
- Requires Redis 5+ (scripts call `TIME` before writing; default effect replication handles this).

## License

[MIT](LICENSE)
