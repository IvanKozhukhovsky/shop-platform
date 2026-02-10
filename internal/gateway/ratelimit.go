package gateway

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/tomasen/realip"
	"github.com/ulule/limiter/v3"
	"github.com/ulule/limiter/v3/drivers/store/memory"
	redisstore "github.com/ulule/limiter/v3/drivers/store/redis"
	"go.uber.org/zap"
)

type RateLimiter struct {
	limiter *limiter.Limiter
	logger  *zap.Logger
}

func NewRateLimiter(rps int, _ int, logger *zap.Logger) *RateLimiter {
	// burst здесь не поддерживается библиотекой ulule/limiter (это не token bucket), поэтому игнорируем параметр
	rate := limiter.Rate{
		Period: time.Second,
		Limit:  int64(rps),
	}

	var store limiter.Store
	redisAddr := os.Getenv("REDIS_ADDR")
	if redisAddr != "" {
		// Use Redis store for distributed rate limiting
		// Create Redis client for limiter
		rdb := redis.NewClient(&redis.Options{
			Addr: redisAddr,
		})
		
		// Test connection
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if err := rdb.Ping(ctx).Err(); err != nil {
			cancel()
			logger.Warn("failed to connect to Redis, falling back to memory", zap.Error(err))
			store = memory.NewStore()
		} else {
			cancel()
			// Use redisstore with options
			redisStore, err := redisstore.NewStoreWithOptions(rdb, limiter.StoreOptions{
				Prefix: "rate_limit",
			})
			if err != nil {
				logger.Warn("failed to create Redis store, falling back to memory", zap.Error(err))
				store = memory.NewStore()
			} else {
				store = redisStore
				logger.Info("using Redis store for rate limiting", zap.String("addr", redisAddr))
			}
		}
	} else {
		// Fallback to memory store for development
		store = memory.NewStore()
		logger.Info("using memory store for rate limiting (REDIS_ADDR not set)")
	}

	// WithTrustForwardHeader влияет на их встроенное middleware; мы сами берём IP, так что можно не передавать.
	instance := limiter.New(store, rate)

	return &RateLimiter{
		limiter: instance,
		logger:  logger,
	}
}

// Middleware returns a rate limiting middleware
func (rl *RateLimiter) Middleware() func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		// Дополнительно можно повесить chi/middleware.RealIP на роутер (r.Use(middleware.RealIP)),
		// но realip.FromRequest и так корректно читает заголовки прокси.
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// Определяем реальный IP (X-Forwarded-For, X-Real-IP, RemoteAddr)
			ip := realip.FromRequest(r)

			limitCtx, err := rl.limiter.Get(r.Context(), ip)
			if err != nil {
				rl.logger.Error("rate limiter error", zap.Error(err))
				next.ServeHTTP(w, r)
				return
			}

			// Заголовки лимита
			w.Header().Set("X-RateLimit-Limit", fmt.Sprintf("%d", limitCtx.Limit))
			w.Header().Set("X-RateLimit-Remaining", fmt.Sprintf("%d", limitCtx.Remaining))
			w.Header().Set("X-RateLimit-Reset", fmt.Sprintf("%d", limitCtx.Reset))

			if limitCtx.Reached {
				// Хедер Retry-After (секунд до сброса)
				secs := limitCtx.Reset - time.Now().Unix()
				if secs < 0 {
					secs = 0
				}
				w.Header().Set("Retry-After", strconv.FormatInt(secs, 10))

				rl.logger.Warn("rate limit exceeded",
					zap.String("ip", ip),
					zap.String("path", r.URL.Path),
				)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusTooManyRequests)
				if _, err := w.Write([]byte(`{"error":"Rate limit exceeded"}`)); err != nil {
					rl.logger.Warn("failed to write rate limit response",
						zap.Error(err),
					)
				}
				return
			}

			next.ServeHTTP(w, r)
		})
	}
}
