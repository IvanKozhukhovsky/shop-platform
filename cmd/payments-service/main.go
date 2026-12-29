package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.uber.org/zap"

	"shop-platform/internal/common"
	"shop-platform/internal/common/dbpool"
	"shop-platform/internal/common/kafka"
	"shop-platform/internal/common/logger"
	otelx "shop-platform/internal/common/otel"
	"shop-platform/internal/common/scope"
	"shop-platform/internal/payments"
)

const (
	// Исправлено: это payments-service, порт по умолчанию 8085
	defaultPort               = "8085"
	defaultDBURL              = "postgres://postgres:postgres@localhost:5433/shop?sslmode=disable&search_path=payments"
	defaultKafkaBrokers       = "localhost:9092"
	defaultKafkaTopic         = "payments.events"
	defaultLogLevel           = "info"
	defaultIdempotencyTTL     = 24 * time.Hour
	defaultOutboxPollInterval = 5 * time.Second
	defaultOutboxBatchSize    = 100
)

func main() {
	cfg := loadConfig()

	log, err := logger.New(cfg.LogLevel)
	if err != nil {
		panic(fmt.Sprintf("failed to initialize logger: %v", err))
	}
	defer common.SyncZapLogger(log)

	log.Info("starting payments-service", zap.String("port", cfg.Port))

	// Корневой контекст отмены по сигналам (современный паттерн)
	rootCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Setup OpenTelemetry
	otelEndpoint := os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
	if otelEndpoint == "" {
		if cfg.JaegerEndpoint != "" {
			otelEndpoint = cfg.JaegerEndpoint
		} else {
			otelEndpoint = "localhost:4317" // Default OTLP gRPC endpoint
		}
	}
	serviceName := os.Getenv("OTEL_SERVICE_NAME")
	if serviceName == "" {
		serviceName = "payments-service"
	}
	shutdownTracer, err := otelx.SetupTracer(context.Background(), serviceName, otelEndpoint)
	if err != nil {
		log.Warn("Failed to setup tracing", zap.Error(err))
	} else {
		defer func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := shutdownTracer(ctx); err != nil {
				log.Error("Error shutting down tracer", zap.Error(err))
			}
		}()
	}

	// Подключение к БД
	poolCfg, err := pgxpool.ParseConfig(cfg.DBURL)
	if err != nil {
		log.Fatal("failed to parse database URL", zap.Error(err))
	}
	if err := dbpool.ApplyEnvToConfig(poolCfg); err != nil {
		log.Fatal("invalid DB pool env", zap.Error(err))
	}
	pool, err := pgxpool.NewWithConfig(rootCtx, poolCfg)
	if err != nil {
		log.Fatal("failed to connect to database", zap.Error(err))
	}
	defer pool.Close()

	if err := pool.Ping(rootCtx); err != nil {
		log.Fatal("failed to ping database", zap.Error(err))
	}
	log.Info("database connection established")

	policy, err := scope.Load(os.Getenv("PAYMENTS_ACCESS_FILE"))
	if err != nil {
		log.Fatal("invalid payment access policy", zap.Error(err))
	}
	operators, err := scope.LoadOperators(os.Getenv("PAYMENTS_OPERATOR_ACCESS_FILE"), policy)
	if err != nil {
		log.Fatal("invalid payment operator access policy", zap.Error(err))
	}
	if policy != nil {
		if err := kafka.RequireMTLS(); err != nil {
			log.Fatal("invalid Kafka identity", zap.Error(err))
		}
	}

	// Kafka producer
	kafkaProducer, err := kafka.NewProducer(cfg.KafkaBrokers, log)
	if err != nil {
		log.Fatal("failed to create Kafka producer", zap.Error(err))
	}
	defer common.CloseAndLog(kafkaProducer, log, "kafka producer")

	// Verify Kafka connection
	if err := kafkaProducer.Ping(); err != nil {
		log.Fatal("failed to ping kafka", zap.Error(err))
	}
	log.Info("kafka connection established")

	// Readiness flag
	ready := atomic.Bool{}
	ready.Store(true)

	// Компоненты
	repo := payments.NewRepository(pool, log)
	metrics := payments.NewMetrics()
	if err := repo.ValidateScopes(rootCtx, policy); err != nil {
		log.Fatal("payment scope validation failed", zap.Error(err))
	}
	providerRegistry, err := repo.ConfigureConnections(rootCtx, policy, os.Getenv("PAYMENTS_CONNECTIONS_FILE"))
	if err != nil {
		log.Fatal("failed to init payment providers", zap.Error(err))
	}
	log.Info("payment routing configured", zap.Bool("scoped", policy != nil))
	service := payments.NewService(repo, log, metrics, cfg.IdempotencyTTL, providerRegistry)
	token := strings.TrimSpace(os.Getenv("PAYMENTS_SERVICE_TOKEN"))
	if policy == nil && token == "" {
		log.Fatal("PAYMENTS_SERVICE_TOKEN must be set")
	}
	signingSecret := strings.TrimSpace(os.Getenv("PAYMENT_STRIPE_WEBHOOK_SECRET"))
	if _, ok := providerRegistry.ByName(payments.ProviderStripe); ok && signingSecret == "" {
		log.Fatal("Stripe requires PAYMENT_STRIPE_WEBHOOK_SECRET")
	}
	handler := payments.NewHandler(service, log, token, signingSecret)
	go service.Reconcile(rootCtx)

	// Outbox worker (со своим Start/Stop)
	outboxWorker := payments.NewOutboxWorker(
		repo,
		kafkaProducer,
		cfg.KafkaTopic,
		log,
		cfg.OutboxPollInterval,
		cfg.OutboxBatchSize,
	)
	outboxWorker.Start()
	defer outboxWorker.Stop()

	// Горутинa периодической очистки идемпотентности с корректной остановкой по rootCtx
	go func(ctx context.Context) {
		ticker := time.NewTicker(1 * time.Hour)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				cleanupCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
				if err := repo.CleanupExpiredIdempotencyKeys(cleanupCtx); err != nil {
					log.Error("failed to cleanup expired idempotency keys", zap.Error(err))
				}
				cancel()
			}
		}
	}(rootCtx)

	// HTTP роутер
	r := chi.NewRouter()
	r.Use(paymentRequestID)
	r.Use(middleware.RealIP)
	r.Use(middleware.Recoverer)
	r.Use(common.OTELHTTPMiddleware(serviceName))
	r.Use(common.HTTPZapAccessLog(log))
	r.Use(common.PrometheusMiddleware)
	// Prometheus
	r.Handle("/metrics", promhttp.Handler())

	// Health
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
		// Verify Kafka connection
		if err := kafkaProducer.Ping(); err != nil {
			if err := common.WriteJSONBytes(w, http.StatusServiceUnavailable, []byte(`{"status":"not ready","reason":"kafka unavailable"}`)); err != nil {
				log.Warn("failed to write kafka readiness response", zap.Error(err))
			}
			return
		}
		if err := common.WriteJSONBytes(w, http.StatusOK, []byte(`{"status":"ready"}`)); err != nil {
			log.Warn("failed to write readiness response", zap.Error(err))
		}
	})

	// Маршруты платежей
	if policy == nil {
		handler.RegisterRoutes(r)
	} else {
		handler.RegisterScopedRoutes(r, policy)
		if operators != nil {
			handler.RegisterSupportRoutes(r, operators)
		}
	}

	// HTTP сервер
	srv := &http.Server{
		Addr:         ":" + cfg.Port,
		Handler:      r,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	// Запуск сервера
	go func() {
		log.Info("payments-service started", zap.String("addr", srv.Addr))
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal("server failed", zap.Error(err))
		}
	}()

	// Ожидаем сигнал
	<-rootCtx.Done()
	log.Info("shutting down payments-service")

	// Мягкая остановка HTTP-сервера
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Error("server shutdown error", zap.Error(err))
	}

	log.Info("payments-service stopped")
}

func paymentRequestID(next http.Handler) http.Handler {
	withID := middleware.RequestID(next)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The access log emits this value. Always generate a local ID on
		// support requests rather than copying a caller-controlled header.
		if strings.Contains(r.URL.Path, "/support/") {
			r.Header.Del(middleware.RequestIDHeader)
		}
		withID.ServeHTTP(w, r)
	})
}

type config struct {
	Port               string
	DBURL              string
	KafkaBrokers       []string
	KafkaTopic         string
	LogLevel           string
	IdempotencyTTL     time.Duration
	OutboxPollInterval time.Duration
	OutboxBatchSize    int
	JaegerEndpoint     string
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
	for i, b := range kafkaBrokers {
		kafkaBrokers[i] = strings.TrimSpace(b)
	}

	kafkaTopic := os.Getenv("KAFKA_TOPIC")
	if kafkaTopic == "" {
		kafkaTopic = defaultKafkaTopic
	}

	logLevel := os.Getenv("LOG_LEVEL")
	if logLevel == "" {
		logLevel = defaultLogLevel
	}

	idempotencyTTL := defaultIdempotencyTTL
	if ittl := os.Getenv("IDEMPOTENCY_TTL"); ittl != "" {
		if d, err := time.ParseDuration(ittl); err == nil && d > 0 {
			idempotencyTTL = d
		}
	}

	outboxPollInterval := defaultOutboxPollInterval
	if opi := os.Getenv("OUTBOX_POLL_INTERVAL"); opi != "" {
		if d, err := time.ParseDuration(opi); err == nil && d > 0 {
			outboxPollInterval = d
		}
	}

	outboxBatchSize := defaultOutboxBatchSize
	if obs := os.Getenv("OUTBOX_BATCH_SIZE"); obs != "" {
		if n, err := strconv.Atoi(obs); err == nil && n > 0 {
			outboxBatchSize = n
		}
	}

	jaegerEndpoint := os.Getenv("JAEGER_ENDPOINT")
	return &config{
		Port:               port,
		DBURL:              dbURL,
		KafkaBrokers:       kafkaBrokers,
		KafkaTopic:         kafkaTopic,
		LogLevel:           logLevel,
		IdempotencyTTL:     idempotencyTTL,
		OutboxPollInterval: outboxPollInterval,
		OutboxBatchSize:    outboxBatchSize,
		JaegerEndpoint:     jaegerEndpoint,
	}
}
