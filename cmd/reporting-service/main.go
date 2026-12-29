package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/go-chi/cors"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.uber.org/zap"

	"shop-platform/internal/common"
	"shop-platform/internal/common/dbpool"
	"shop-platform/internal/common/kafka"
	"shop-platform/internal/common/logger"
	otelx "shop-platform/internal/common/otel"
	"shop-platform/internal/common/scope"
	"shop-platform/internal/reporting"
)

const (
	defaultPort         = "8087"
	defaultDBURL        = "postgres://postgres:postgres@localhost:5433/shop?sslmode=disable&search_path=reporting"
	defaultKafkaBrokers = "localhost:9092"
	defaultKafkaGroupID = "reporting-service"
	defaultLogLevel     = "info"
)

func main() {
	cfg := loadConfig()

	log, err := logger.New(cfg.LogLevel)
	if err != nil {
		panic(fmt.Sprintf("failed to initialize logger: %v", err))
	}
	defer common.SyncZapLogger(log)

	log.Info("starting reporting-service", zap.String("port", cfg.Port))
	policy, err := scope.Load(os.Getenv("REPORTING_ACCESS_FILE"))
	if err != nil {
		log.Fatal("invalid reporting policy", zap.Error(err))
	}
	if policy != nil {
		if err := kafka.RequireMTLS(); err != nil {
			log.Fatal("invalid scoped Kafka configuration", zap.Error(err))
		}
	}

	// Setup OpenTelemetry
	otelEndpoint := os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
	if otelEndpoint == "" {
		otelEndpoint = "localhost:4317" // Default OTLP gRPC endpoint
	}
	serviceName := os.Getenv("OTEL_SERVICE_NAME")
	if serviceName == "" {
		serviceName = "reporting-service"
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

	// Connect to database
	poolCfg, err := pgxpool.ParseConfig(cfg.DBURL)
	if err != nil {
		log.Fatal("failed to parse database URL", zap.Error(err))
	}
	if err := dbpool.ApplyEnvToConfig(poolCfg); err != nil {
		log.Fatal("invalid DB pool env", zap.Error(err))
	}
	pool, err := pgxpool.NewWithConfig(context.Background(), poolCfg)
	if err != nil {
		log.Fatal("failed to connect to database", zap.Error(err))
	}
	defer pool.Close()

	// Verify connection
	if err := pool.Ping(context.Background()); err != nil {
		log.Fatal("failed to ping database", zap.Error(err))
	}
	log.Info("database connection established")

	// Initialize components
	repo := reporting.NewRepository(pool, log)
	if policy != nil {
		repo = reporting.NewScopedRepository(pool, log, policy.Pairs())
	}
	if err := repo.ValidateScopes(context.Background()); err != nil {
		log.Fatal("invalid reporting scopes", zap.Error(err))
	}
	service := reporting.NewService(repo, log)
	handler := reporting.NewHandler(service, log)

	// Setup Kafka consumer
	consumer, err := kafka.NewConsumer(cfg.KafkaBrokers, cfg.KafkaGroupID, log)
	if err != nil {
		log.Fatal("failed to create Kafka consumer", zap.Error(err))
	}
	defer common.CloseAndLog(consumer, log, "kafka consumer")

	// Readiness flag (consumer doesn't have Ping, but we can check if it's created)
	ready := atomic.Bool{}
	ready.Store(true)

	// Create event handler
	eventHandler := func(ctx context.Context, event *kafka.Event) error {
		return service.HandleEvent(ctx, event)
	}

	// Topics to consume
	topics := []string{"orders.events"}

	// Start consuming events
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	consumerHandler := kafka.NewConsumerGroupHandler(eventHandler, log)
	if err := consumer.Consume(ctx, topics, consumerHandler); err != nil {
		log.Fatal("failed to start consuming", zap.Error(err))
	}
	log.Info("Kafka consumer started", zap.Strings("topics", topics))

	// Setup router
	r := chi.NewRouter()
	r.Use(middleware.RequestID)
	r.Use(middleware.RealIP)
	r.Use(middleware.Recoverer)
	r.Use(common.OTELHTTPMiddleware(serviceName))
	r.Use(common.HTTPZapAccessLog(log))
	r.Use(common.PrometheusMiddleware)
	r.Use(cors.Handler(cors.Options{
		AllowedOrigins:   []string{"*"},
		AllowedMethods:   []string{"GET", "POST", "PUT", "DELETE", "OPTIONS"},
		AllowedHeaders:   []string{"Accept", "Authorization", "Content-Type"},
		ExposedHeaders:   []string{"Link"},
		AllowCredentials: true,
		MaxAge:           300,
	}))

	// Prometheus metrics endpoint
	r.Handle("/metrics", promhttp.Handler())

	// Health check
	r.Get("/health", func(w http.ResponseWriter, _ *http.Request) {
		if err := common.WriteJSONBytes(w, http.StatusOK, []byte(`{"status":"ok"}`)); err != nil {
			log.Warn("failed to write health response", zap.Error(err))
		}
	})

	// Readiness probe
	r.Get("/ready", func(w http.ResponseWriter, r *http.Request) {
		if !ready.Load() {
			if err := common.WriteJSONBytes(w, http.StatusServiceUnavailable, []byte(`{"status":"starting"}`)); err != nil {
				log.Warn("failed to write readiness response", zap.Error(err))
			}
			return
		}
		// Verify DB connection
		if err := pool.Ping(r.Context()); err != nil {
			if err := common.WriteJSONBytes(w, http.StatusServiceUnavailable, []byte(`{"status":"not ready","reason":"database unavailable"}`)); err != nil {
				log.Warn("failed to write database readiness response", zap.Error(err))
			}
			return
		}
		if err := common.WriteJSONBytes(w, http.StatusOK, []byte(`{"status":"ready"}`)); err != nil {
			log.Warn("failed to write readiness response", zap.Error(err))
		}
	})

	// Register reporting routes
	if policy != nil {
		handler.RegisterScopedRoutes(r, policy)
	} else {
		handler.RegisterRoutes(r)
	}

	// Start server
	srv := &http.Server{
		Addr:         ":" + cfg.Port,
		Handler:      r,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	go func() {
		log.Info("reporting-service started", zap.String("addr", srv.Addr))
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal("server failed", zap.Error(err))
		}
	}()

	// Graceful shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Info("shutting down reporting-service")

	// Cancel Kafka consumer context
	cancel()

	// Shutdown HTTP server
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer shutdownCancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Error("server shutdown error", zap.Error(err))
	}

	log.Info("reporting-service stopped")
}

type config struct {
	Port         string
	DBURL        string
	KafkaBrokers []string
	KafkaGroupID string
	LogLevel     string
}

func loadConfig() *config {
	port := os.Getenv("PORT")
	if port == "" {
		port = defaultPort
	}

	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		dbURL = defaultDBURL
	}

	kafkaBrokersStr := os.Getenv("KAFKA_BROKERS")
	if kafkaBrokersStr == "" {
		kafkaBrokersStr = defaultKafkaBrokers
	}
	kafkaBrokers := strings.Split(kafkaBrokersStr, ",")
	for i, broker := range kafkaBrokers {
		kafkaBrokers[i] = strings.TrimSpace(broker)
	}

	kafkaGroupID := os.Getenv("KAFKA_GROUP_ID")
	if kafkaGroupID == "" {
		kafkaGroupID = defaultKafkaGroupID
	}

	logLevel := os.Getenv("LOG_LEVEL")
	if logLevel == "" {
		logLevel = defaultLogLevel
	}

	return &config{
		Port:         port,
		DBURL:        dbURL,
		KafkaBrokers: kafkaBrokers,
		KafkaGroupID: kafkaGroupID,
		LogLevel:     logLevel,
	}
}
