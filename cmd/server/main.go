// Example server: Redis-backed limit shared across instances, with a local
// in-memory fallback if Redis goes down, and graceful shutdown.
//
//	REDIS_ADDR=localhost:6379 go run ./cmd/server
//	for i in $(seq 1 15); do curl -s -o /dev/null -w "%{http_code}\n" localhost:8080/api/hello; done
//	for i in $(seq 1 5); do curl -s -o /dev/null -w "%{http_code}\n" -X POST localhost:8080/api/otp; done
package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"

	"github.com/meojaswi/Throttle/limiter"
	"github.com/meojaswi/Throttle/middleware"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	// Defaults: 5 req/s steady, bursts of 10, keyed by the TCP peer address.
	rule := limiter.Rule{Rate: 5, Burst: 10}
	keyFunc := middleware.KeyFunc(middleware.KeyByIP)
	var err error
	if v := os.Getenv("RATE"); v != "" {
		if rule.Rate, err = strconv.ParseFloat(v, 64); err != nil {
			fatal(log, "RATE", err)
		}
	}
	if v := os.Getenv("BURST"); v != "" {
		if rule.Burst, err = strconv.Atoi(v); err != nil {
			fatal(log, "BURST", err)
		}
	}
	if v := os.Getenv("TRUSTED_PROXIES"); v != "" {
		var trusted []*net.IPNet
		for _, c := range strings.Split(v, ",") {
			_, n, err := net.ParseCIDR(strings.TrimSpace(c))
			if err != nil {
				fatal(log, "TRUSTED_PROXIES", err)
			}
			trusted = append(trusted, n)
		}
		keyFunc = middleware.KeyByTrustedProxyIP(trusted)
	}

	// Labels are route and outcome only: a per-client label would create one
	// series per IP.
	reqs := promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "throttle_requests_total",
		Help: "Rate limited requests by route and outcome (allowed, limited, error).",
	}, []string{"route", "outcome"})
	dur := promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "throttle_limiter_duration_seconds",
		Help:    "Duration of the limiter call.",
		Buckets: []float64{.0001, .00025, .0005, .001, .0025, .005, .01, .025, .05, .1},
	}, []string{"route"})
	trips := promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "throttle_fallback_trips_total",
		Help: "Times the Redis limiter failed and the breaker switched to the local limiter.",
	}, []string{"route"})
	observe := func(route string) func(string, time.Duration) {
		return func(outcome string, d time.Duration) {
			reqs.WithLabelValues(route, outcome).Inc()
			dur.WithLabelValues(route).Observe(d.Seconds())
		}
	}
	helloTrips, otpTrips := trips.WithLabelValues("/api/hello"), trips.WithLabelValues("/api/otp")

	rdb := redis.NewClient(&redis.Options{
		Addr:         getenv("REDIS_ADDR", "localhost:6379"),
		DialTimeout:  200 * time.Millisecond,
		ReadTimeout:  50 * time.Millisecond,
		WriteTimeout: 50 * time.Millisecond,
		PoolSize:     50,
	})
	defer rdb.Close()

	primary, err := limiter.NewRedis(rdb, rule, "rl:api:")
	must(err)
	local, err := limiter.NewMemory(rule)
	must(err)
	defer local.Close()

	lim := &limiter.Fallback{
		Primary:   primary,
		Secondary: local,
		OnError: func(err error) {
			helloTrips.Inc()
			log.Warn("redis limiter down, using local fallback", "err", err)
		},
	}

	rl := middleware.RateLimit(middleware.Options{
		Limiter:  lim,
		KeyFunc:  keyFunc,
		FailOpen: true,
		Logger:   log,
		Observe:  observe("/api/hello"),
	})

	// OTP: hard quota (3 per rolling minute, no bursts) via the sliding
	// window counter, and fail closed — never send unlimited OTPs.
	otpRule := limiter.WindowRule{Limit: 3, Window: time.Minute}
	otpPrimary, err := limiter.NewRedisWindow(rdb, otpRule, "rl:otp:")
	must(err)
	otpLocal, err := limiter.NewMemoryWindow(otpRule)
	must(err)
	defer otpLocal.Close()

	otpRL := middleware.RateLimit(middleware.Options{
		Limiter: &limiter.Fallback{
			Primary:   otpPrimary,
			Secondary: otpLocal,
			OnError: func(err error) {
				otpTrips.Inc()
				log.Warn("redis otp limiter down, using local fallback", "err", err)
			},
		},
		KeyFunc:  keyFunc,
		FailOpen: false,
		Logger:   log,
		Observe:  observe("/api/otp"),
	})

	mux := http.NewServeMux()
	mux.Handle("POST /api/otp", otpRL(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte("otp sent\n"))
	})))
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")) })
	mux.Handle("GET /api/hello", rl(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte("hello\n"))
	})))

	srv := &http.Server{
		Addr:              ":" + getenv("PORT", "8080"),
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		log.Info("listening", "addr", srv.Addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("server failed", "err", err)
			os.Exit(1)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)
}

func getenv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

// fatal exits on a bad environment value, naming the variable.
func fatal(log *slog.Logger, name string, err error) {
	log.Error("invalid environment variable", "name", name, "err", err)
	os.Exit(1)
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}
