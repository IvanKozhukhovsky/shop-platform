package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/go-chi/cors"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.uber.org/zap"

	"shop-platform/internal/common"
	"shop-platform/internal/common/logger"
	otelx "shop-platform/internal/common/otel"
	"shop-platform/internal/gateway"
)

func main() {
	cfg := gateway.LoadConfig()

	log, err := logger.New(cfg.LogLevel)
	if err != nil {
		panic(fmt.Sprintf("failed to initialize logger: %v", err))
	}
	defer common.SyncZapLogger(log)

	log.Info("starting api-gateway", zap.String("port", cfg.Port))

	// Setup OpenTelemetry
	otelEndpoint := os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
	if otelEndpoint == "" {
		otelEndpoint = "localhost:4317" // Default OTLP gRPC endpoint
	}
	serviceName := os.Getenv("OTEL_SERVICE_NAME")
	if serviceName == "" {
		serviceName = "api-gateway"
	}
	shutdownTracer, err := otelx.SetupTracer(context.Background(), serviceName, otelEndpoint)
	if err != nil {
		log.Warn("Failed to setup tracing", zap.Error(err))
	} else {
		defer func() {
			if err := shutdownTracer(context.Background()); err != nil {
				log.Error("Error shutting down tracer", zap.Error(err))
			}
		}()
	}

	r := newRouter(cfg, log, serviceName)

	// Start server
	srv := &http.Server{
		Addr:         ":" + cfg.Port,
		Handler:      r,
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 30 * time.Second,
		IdleTimeout:  120 * time.Second,
	}

	go func() {
		log.Info("api-gateway started", zap.String("addr", srv.Addr))
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal("server failed", zap.Error(err))
		}
	}()

	// Graceful shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Info("shutting down api-gateway")

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := srv.Shutdown(ctx); err != nil {
		log.Error("server shutdown error", zap.Error(err))
	}

	log.Info("api-gateway stopped")
}

func newRouter(cfg *gateway.Config, log *zap.Logger, serviceName string) http.Handler {
	// Initialize JWT validator
	jwtValidator := gateway.NewJWTValidator(cfg.JWTSecret, log)

	// Initialize rate limiter
	rateLimiter := gateway.NewRateLimiter(cfg.RateLimitRPS, cfg.RateLimitBurst, log)

	// Create reverse proxies for each service
	authProxy, err := gateway.NewProxy(cfg.Services.Auth, log)
	if err != nil {
		log.Fatal("failed to create auth proxy", zap.Error(err))
	}

	catalogProxy, err := gateway.NewProxy(cfg.Services.Catalog, log)
	if err != nil {
		log.Fatal("failed to create catalog proxy", zap.Error(err))
	}

	inventoryProxy, err := gateway.NewProxy(cfg.Services.Inventory, log)
	if err != nil {
		log.Fatal("failed to create inventory proxy", zap.Error(err))
	}

	ordersProxy, err := gateway.NewOrdersProxy(cfg.Services.Orders, cfg.OrdersServiceToken, log)
	if err != nil {
		log.Fatal("failed to create orders proxy", zap.Error(err))
	}

	paymentsProxy, err := gateway.NewStripeWebhookProxy(cfg.Services.Payments, log)
	if err != nil {
		log.Fatal("failed to create payments proxy", zap.Error(err))
	}

	notificationsProxy, err := gateway.NewProxy(cfg.Services.Notifications, log)
	if err != nil {
		log.Fatal("failed to create notifications proxy", zap.Error(err))
	}

	reportingProxy, err := gateway.NewProxy(cfg.Services.Reporting, log)
	if err != nil {
		log.Fatal("failed to create reporting proxy", zap.Error(err))
	}

	// Setup router
	r := chi.NewRouter()

	// Middleware
	r.Use(middleware.RequestID)
	r.Use(middleware.RealIP)
	r.Use(middleware.Recoverer)
	r.Use(common.OTELHTTPMiddleware(serviceName))
	if os.Getenv("GATEWAY_DISABLE_REQUEST_LOGGER") != "true" {
		r.Use(common.HTTPZapAccessLog(log))
	}
	r.Use(common.PrometheusMiddleware)
	r.Use(rateLimiter.Middleware())
	r.Use(cors.Handler(cors.Options{
		AllowedOrigins:   []string{"*"},
		AllowedMethods:   []string{"GET", "POST", "PUT", "DELETE", "OPTIONS", "PATCH"},
		AllowedHeaders:   []string{"Accept", "Authorization", "Content-Type", "Idempotency-Key", "X-Request-ID", "X-Trace-Id", "trace_id"},
		ExposedHeaders:   []string{"X-Request-ID", "trace_id"},
		AllowCredentials: true,
		MaxAge:           300,
	}))

	// Prometheus metrics endpoint (public)
	r.Handle("/metrics", promhttp.Handler())

	// Health check (public)
	r.Get("/health", func(w http.ResponseWriter, _ *http.Request) {
		if err := common.WriteJSONBytes(w, http.StatusOK, []byte(`{"status":"ok"}`)); err != nil {
			log.Warn("failed to write health response", zap.Error(err))
		}
	})

	// Readiness probe (gateway doesn't have external dependencies, just checks if it's running)
	r.Get("/ready", func(w http.ResponseWriter, _ *http.Request) {
		if err := common.WriteJSONBytes(w, http.StatusOK, []byte(`{"status":"ready"}`)); err != nil {
			log.Warn("failed to write readiness response", zap.Error(err))
		}
	})

	// Public routes (no JWT required)
	r.Route("/auth", func(r chi.Router) {
		r.Mount("/", authProxy)
	})

	// Payments verifies the signature over the original body. Payment commands
	// are internal and must never be mounted on the public router.
	if cfg.OrdersAccess != nil {
		r.Post("/api/v2/payments/webhooks/stripe/{connection_id}", func(w http.ResponseWriter, r *http.Request) {
			raw := chi.URLParam(r, "connection_id")
			id, err := uuid.Parse(raw)
			if err != nil || id == uuid.Nil || id.String() != raw {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			paymentsProxy.ServeHTTP(w, r)
		})
	} else {
		r.Post("/api/v1/payments/webhooks/stripe", paymentsProxy.ServeHTTP)
	}

	// Protected routes (require JWT)
	r.Group(func(r chi.Router) {
		r.Use(jwtValidator.Middleware())

		// In v2 only explicitly granted resources are reachable. In particular
		// do not mount the v1 aliases or the notification test endpoint.
		if cfg.OrdersAccess != nil {
			gateway.RegisterScopedOrders(r, cfg, log)
			gateway.RegisterScopedInstruments(r, cfg, log)
			gateway.RegisterScopedStore(r, cfg, log)
			return
		}

		r.Route("/catalog", func(r chi.Router) {
			r.Mount("/", catalogProxy.RoutePrefix("/catalog"))
		})

		r.Route("/api/v1/products", func(r chi.Router) {
			// Don't strip prefix - catalog-service expects full path
			r.Mount("/", catalogProxy)
		})

		r.Route("/inventory", func(r chi.Router) {
			r.Mount("/", inventoryProxy.RoutePrefix("/inventory"))
		})

		r.Route("/api/v1/stocks", func(r chi.Router) {
			// Don't strip prefix - inventory-service expects full path
			r.Mount("/", inventoryProxy)
		})

		r.Route("/api/v1/reservations", func(r chi.Router) {
			// Don't strip prefix - inventory-service expects full path
			r.Mount("/", inventoryProxy)
		})

		r.Route("/orders", func(r chi.Router) {
			r.Mount("/", ordersProxy.RoutePrefix("/orders"))
		})
		r.Route("/api/v1/orders", func(r chi.Router) {
			r.Mount("/", ordersProxy)
		})

		r.Route("/notifications", func(r chi.Router) {
			r.Mount("/", notificationsProxy.RoutePrefix("/notifications"))
		})

		r.Route("/api/v1/notifications", func(r chi.Router) {
			r.Mount("/", notificationsProxy.RoutePrefix("/api/v1/notifications"))
		})

		r.Route("/reports", func(r chi.Router) {
			r.Mount("/", reportingProxy.RoutePrefix("/reports"))
		})

		r.Route("/api/v1/reports", func(r chi.Router) {
			r.Mount("/", reportingProxy)
		})
	})

	return r
}
