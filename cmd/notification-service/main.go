package main

import (
	"context"
	"encoding/json"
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
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.uber.org/zap"

	"shop-platform/internal/common"
	"shop-platform/internal/common/dbpool"
	"shop-platform/internal/common/kafka"
	"shop-platform/internal/common/logger"
	otelx "shop-platform/internal/common/otel"
	"shop-platform/internal/notification"
)

const (
	defaultPort         = "8087"
	defaultDBURL        = "postgres://postgres:postgres@localhost:5433/shop?sslmode=disable&search_path=notifications"
	defaultKafkaBrokers = "localhost:9092"
	defaultKafkaGroupID = "notification-service"
	defaultLogLevel     = "info"
	retryInterval       = 30 * time.Second
)

func main() {
	cfg := loadConfig()

	log, err := logger.New(cfg.LogLevel)
	if err != nil {
		panic(fmt.Sprintf("failed to initialize logger: %v", err))
	}
	defer common.SyncZapLogger(log)

	log.Info("starting notification-service", zap.String("port", cfg.Port))

	// Setup OpenTelemetry
	otelEndpoint := os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
	if otelEndpoint == "" {
		otelEndpoint = "localhost:4317" // Default OTLP gRPC endpoint
	}
	serviceName := os.Getenv("OTEL_SERVICE_NAME")
	if serviceName == "" {
		serviceName = "notification-service"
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

	// DB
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

	if err := pool.Ping(context.Background()); err != nil {
		log.Fatal("failed to ping database", zap.Error(err))
	}
	log.Info("database connection established")

	// Components
	repo := notification.NewRepository(pool, log)
	metrics := notification.NewMetrics()
	service := notification.NewService(repo, log, metrics, cfg.WebhookURLs)
	handler := notification.NewHandler(service, log)

	// Kafka consumer
	consumer, err := kafka.NewConsumer(cfg.KafkaBrokers, cfg.KafkaGroupID, log)
	if err != nil {
		log.Fatal("failed to create Kafka consumer", zap.Error(err))
	}
	defer common.CloseAndLog(consumer, log, "kafka consumer")

	// Readiness flag (consumer doesn't have Ping, but we can check if it's created)
	ready := atomic.Bool{}
	ready.Store(true)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	topics := []string{"orders.events"}

	// Оборачиваем функцию-обработчик в ConsumerGroupHandler
	eventHandler := func(ctx context.Context, event *kafka.Event) error {
		// Интересуют только order.confirmed / order.failed
		if event.EventType != "order.confirmed" && event.EventType != "order.failed" {
			return nil
		}

		var payload map[string]interface{}
		if err := json.Unmarshal(event.Data, &payload); err != nil {
			log.Error("failed to unmarshal event data", zap.Error(err))
			return err
		}

		aggregateID, err := uuid.Parse(event.AggregateID)
		if err != nil {
			log.Error("failed to parse aggregate_id", zap.Error(err), zap.String("aggregate_id", event.AggregateID))
			return err
		}

		return service.ProcessOrderEvent(ctx, event.EventType, event.EventID, aggregateID, payload)
	}

	consumerHandler := kafka.NewConsumerGroupHandler(eventHandler, log)

	if err := consumer.Consume(ctx, topics, consumerHandler); err != nil {
		log.Fatal("failed to start consumer", zap.Error(err))
	}
	log.Info("Kafka consumer started", zap.Strings("topics", topics))

	// Periodic retry worker
	go func() {
		ticker := time.NewTicker(retryInterval)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				if err := service.RetryFailedDeliveries(context.Background()); err != nil {
					log.Error("retry failed deliveries error", zap.Error(err))
				}
			case <-ctx.Done():
				return
			}
		}
	}()

	// HTTP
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

	r.Handle("/metrics", promhttp.Handler())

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

	handler.RegisterRoutes(r)

	srv := &http.Server{
		Addr:         ":" + cfg.Port,
		Handler:      r,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	go func() {
		log.Info("notification-service started", zap.String("addr", srv.Addr))
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal("server failed", zap.Error(err))
		}
	}()

	// Graceful shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Info("shutting down notification-service")

	cancel()

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer shutdownCancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Error("server shutdown error", zap.Error(err))
	}

	log.Info("notification-service stopped")
}

type config struct {
	Port         string
	DBURL        string
	KafkaBrokers []string
	KafkaGroupID string
	WebhookURLs  []string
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

	kafkaBrokers := os.Getenv("KAFKA_BROKERS")
	if kafkaBrokers == "" {
		kafkaBrokers = defaultKafkaBrokers
	}

	kafkaGroupID := os.Getenv("KAFKA_GROUP_ID")
	if kafkaGroupID == "" {
		kafkaGroupID = defaultKafkaGroupID
	}

	webhookURLs := []string{}
	if webhooks := os.Getenv("WEBHOOK_URLS"); webhooks != "" {
		webhookURLs = strings.Split(webhooks, ",")
		for i, url := range webhookURLs {
			webhookURLs[i] = strings.TrimSpace(url)
		}
	}

	logLevel := os.Getenv("LOG_LEVEL")
	if logLevel == "" {
		logLevel = defaultLogLevel
	}

	return &config{
		Port:         port,
		DBURL:        dbURL,
		KafkaBrokers: strings.Split(kafkaBrokers, ","),
		KafkaGroupID: kafkaGroupID,
		WebhookURLs:  webhookURLs,
		LogLevel:     logLevel,
	}
}
