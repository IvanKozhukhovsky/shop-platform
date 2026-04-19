package main

import (
	"context"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/go-chi/cors"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"shop-platform/internal/auth"
	"shop-platform/internal/common"
	"shop-platform/internal/common/dbpool"
	otelx "shop-platform/internal/common/otel"
)

func main() {
	// Load configuration
	cfg := common.LoadConfig()

	// Setup logger
	logger := common.SetupLogger(cfg.LogLevel)
	logger.Info("Starting auth-service", "port", cfg.Port)

	// Setup OpenTelemetry
	otelEndpoint := os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
	if otelEndpoint == "" {
		otelEndpoint = "localhost:4317" // Default OTLP gRPC endpoint
	}
	serviceName := os.Getenv("OTEL_SERVICE_NAME")
	if serviceName == "" {
		serviceName = "auth-service"
	}
	shutdownTracer, err := otelx.SetupTracer(context.Background(), serviceName, otelEndpoint)
	if err != nil {
		logger.Error("Failed to setup tracing", "error", err)
	} else {
		defer func() {
			if err := shutdownTracer(context.Background()); err != nil {
				logger.Error("Error shutting down tracer", "error", err)
			}
		}()
	}

	// Connect to database
	poolCfg, err := pgxpool.ParseConfig(cfg.DatabaseURL)
	if err != nil {
		logger.Error("Failed to parse database URL", "error", err)
		os.Exit(1)
	}
	if err := dbpool.ApplyEnvToConfig(poolCfg); err != nil {
		logger.Error("Invalid DB pool env", "error", err)
		os.Exit(1)
	}
	db, err := pgxpool.NewWithConfig(context.Background(), poolCfg)
	if err != nil {
		logger.Error("Failed to connect to database", "error", err)
		os.Exit(1)
	}
	defer db.Close()

	// Verify database connection
	if err := db.Ping(context.Background()); err != nil {
		logger.Error("Failed to ping database", "error", err)
		os.Exit(1)
	}
	logger.Info("Connected to database")

	// Readiness flag
	ready := atomic.Bool{}
	ready.Store(true) // Auth service only needs DB, which is already verified

	// Create repository
	repo := auth.NewRepository(db)

	// Create JWT service
	jwtService := auth.NewJWTService(cfg.JWTSecret, cfg.JWTRefreshSecret, cfg.JWTExpiration, cfg.RefreshExpiration)

	// Create auth service
	serviceConfig := &auth.Config{
		JWTSecret:         cfg.JWTSecret,
		JWTRefreshSecret:  cfg.JWTRefreshSecret,
		JWTExpiration:     cfg.JWTExpiration,
		RefreshExpiration: cfg.RefreshExpiration,
	}
	authService := auth.NewService(repo, jwtService, serviceConfig)

	// Create handler
	handler := auth.NewHandler(authService, jwtService, logger)

	// Setup router
	r := chi.NewRouter()

	// Middleware
	r.Use(middleware.RequestID)
	r.Use(middleware.RealIP)
	r.Use(middleware.Recoverer)
	r.Use(common.OTELHTTPMiddleware(serviceName))
	r.Use(common.HTTPSlogAccessLog(logger))
	r.Use(common.PrometheusMiddleware)
	r.Use(middleware.Timeout(60 * time.Second))

	// CORS
	r.Use(cors.Handler(cors.Options{
		AllowedOrigins:   []string{"*"},
		AllowedMethods:   []string{"GET", "POST", "PUT", "DELETE", "OPTIONS"},
		AllowedHeaders:   []string{"Accept", "Authorization", "Content-Type", "X-CSRF-Token"},
		ExposedHeaders:   []string{"Link"},
		AllowCredentials: true,
		MaxAge:           300,
	}))

	// Health check
	r.Get("/health", func(w http.ResponseWriter, _ *http.Request) {
		if err := common.WriteJSONBytes(w, http.StatusOK, []byte(`{"status":"ok"}`)); err != nil {
			logger.Error("Failed to write health response", "error", err)
		}
	})

	// Readiness probe
	r.Get("/ready", func(w http.ResponseWriter, r *http.Request) {
		if !ready.Load() {
			if err := common.WriteJSONBytes(w, http.StatusServiceUnavailable, []byte(`{"status":"starting"}`)); err != nil {
				logger.Error("Failed to write readiness response", "error", err)
			}
			return
		}
		// Verify DB connection is still alive
		if err := db.Ping(r.Context()); err != nil {
			if err := common.WriteJSONBytes(w, http.StatusServiceUnavailable, []byte(`{"status":"not ready","reason":"database unavailable"}`)); err != nil {
				logger.Error("Failed to write readiness response", "error", err)
			}
			return
		}
		if err := common.WriteJSONBytes(w, http.StatusOK, []byte(`{"status":"ready"}`)); err != nil {
			logger.Error("Failed to write readiness response", "error", err)
		}
	})

	// Metrics endpoint
	r.Handle("/metrics", promhttp.Handler())

	// Auth routes
	handler.RegisterRoutes(r)

	// Start server
	srv := &http.Server{
		Addr:         ":" + cfg.Port,
		Handler:      r,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	// Graceful shutdown
	go func() {
		logger.Info("Server starting", "addr", srv.Addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("Server failed to start", "error", err)
			os.Exit(1)
		}
	}()

	// Wait for interrupt signal
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Info("Shutting down server...")

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := srv.Shutdown(ctx); err != nil {
		logger.Error("Server forced to shutdown", "error", err)
		os.Exit(1)
	}

	logger.Info("Server stopped")
}
