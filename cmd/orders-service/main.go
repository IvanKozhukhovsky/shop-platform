package main

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"regexp"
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
	"shop-platform/internal/orders"
)

const (
	defaultPort              = "8084"
	defaultDBURL             = "postgres://postgres:postgres@localhost:5433/shop?sslmode=disable&search_path=orders"
	defaultKafkaBrokers      = "localhost:9092"
	defaultKafkaGroupID      = "orders-service"
	defaultKafkaTopic        = "orders.events"
	defaultPaymentServiceURL = "http://localhost:8085"
	defaultCatalogServiceURL = "http://localhost:8082" // Catalog-service runs on port 8082
	defaultLogLevel          = "info"
	defaultOutboxBatchSize   = 10
	defaultOutboxInterval    = 5 * time.Second
)

func main() {
	cfg := loadConfig()
	if err := cfg.validate(); err != nil {
		panic(err)
	}

	log, err := logger.New(cfg.LogLevel)
	if err != nil {
		panic(fmt.Sprintf("failed to initialize logger: %v", err))
	}
	defer common.SyncZapLogger(log)

	log.Info("starting orders-service", zap.String("port", cfg.Port))

	// Setup OpenTelemetry
	otelEndpoint := os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
	if otelEndpoint == "" {
		otelEndpoint = "localhost:4317" // Default OTLP gRPC endpoint
	}
	serviceName := os.Getenv("OTEL_SERVICE_NAME")
	if serviceName == "" {
		serviceName = "orders-service"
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

	repo := orders.NewRepository(pool, log)
	catalogClient := orders.NewHTTPCatalogClient(cfg.CatalogServiceURL, log)
	paymentClient := orders.NewHTTPPaymentClient(cfg.PaymentServiceURL, cfg.PaymentsToken, log)
	if cfg.OrdersAccess != nil {
		repo = orders.NewScopedRepository(pool, log, cfg.OrdersAccess.Pairs())
		catalogClient = orders.NewScopedCatalogClient(cfg.CatalogServiceURL, cfg.CatalogAccess, log)
		paymentClient = orders.NewScopedPaymentClient(cfg.PaymentServiceURL, cfg.PaymentsAccess, log)
	}
	if err := repo.ValidateScopes(context.Background()); err != nil {
		log.Fatal("invalid Orders database scopes", zap.Error(err))
	}

	// Initialize Kafka producer
	producer, err := kafka.NewProducer(cfg.KafkaBrokers, log)
	if err != nil {
		log.Fatal("failed to create Kafka producer", zap.Error(err))
	}
	defer common.CloseAndLog(producer, log, "kafka producer")

	// Verify Kafka connection
	if err := producer.Ping(); err != nil {
		log.Fatal("failed to ping kafka", zap.Error(err))
	}
	log.Info("kafka connection established")

	// Readiness flag
	ready := atomic.Bool{}
	ready.Store(true)

	// Initialize components
	metrics := orders.NewMetrics()

	service := orders.NewService(repo, log, metrics, paymentClient, catalogClient, cfg.Currency)
	service.SetReservationTTL(cfg.ReservationTTL)
	handler := orders.NewHandler(service, log, metrics)

	// Setup Kafka consumer for inventory and payments events
	consumer, err := kafka.NewConsumer(cfg.KafkaBrokers, cfg.KafkaGroupID, log)
	if err != nil {
		log.Fatal("failed to create Kafka consumer", zap.Error(err))
	}
	defer common.CloseAndLog(consumer, log, "kafka consumer")

	// Create event handler
	eventHandler := func(ctx context.Context, event *kafka.Event) error {
		return service.HandleEvent(ctx, event)
	}

	// Topics to consume
	topics := cfg.topics()

	// Start consuming events
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Start Kafka consumer in background
	consumerHandler := kafka.NewConsumerGroupHandler(eventHandler, log)
	if err := consumer.Consume(ctx, topics, consumerHandler); err != nil {
		log.Fatal("failed to start consuming", zap.Error(err))
	}
	log.Info("Kafka consumer started", zap.Strings("topics", topics))

	// Setup outbox worker
	outboxWorker := orders.NewOutboxWorker(
		repo,
		producer,
		log,
		cfg.KafkaTopic,
		cfg.OutboxBatchSize,
		cfg.OutboxInterval,
	)

	// Start outbox worker in background
	workerCtx, workerCancel := context.WithCancel(context.Background())
	defer workerCancel()
	go outboxWorker.Start(workerCtx)
	go service.RetryPayments(workerCtx)
	log.Info("outbox worker started")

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
		AllowedHeaders:   []string{"Accept", "Authorization", "Content-Type", "X-User-ID"},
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
		// Verify Kafka connection
		if err := producer.Ping(); err != nil {
			if err := common.WriteJSONBytes(w, http.StatusServiceUnavailable, []byte(`{"status":"not ready","reason":"kafka unavailable"}`)); err != nil {
				log.Warn("failed to write kafka readiness response", zap.Error(err))
			}
			return
		}
		if err := common.WriteJSONBytes(w, http.StatusOK, []byte(`{"status":"ready"}`)); err != nil {
			log.Warn("failed to write readiness response", zap.Error(err))
		}
	})

	// Register order routes
	if cfg.OrdersAccess != nil {
		handler.RegisterScopedRoutes(r, cfg.OrdersAccess)
	} else {
		handler.RegisterRoutes(r, cfg.OrdersToken)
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
		log.Info("orders-service started", zap.String("addr", srv.Addr))
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal("server failed", zap.Error(err))
		}
	}()

	// Graceful shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Info("shutting down orders-service")

	// Stop outbox worker
	outboxWorker.Stop()
	workerCancel()

	// Cancel Kafka consumer context
	cancel()

	// Shutdown server
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer shutdownCancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Error("server shutdown error", zap.Error(err))
	}

	log.Info("orders-service stopped")
}

type config struct {
	ReservationTTL                              time.Duration
	OrdersAccess, PaymentsAccess, CatalogAccess *scope.Policy
	Currency                                    string
	PaymentsToken                               string
	OrdersToken                                 string
	Port                                        string
	DBURL                                       string
	KafkaBrokers                                []string
	KafkaGroupID                                string
	KafkaTopic                                  string
	PaymentServiceURL                           string
	CatalogServiceURL                           string
	LogLevel                                    string
	OutboxBatchSize                             int
	OutboxInterval                              time.Duration
}

func (c *config) validate() error {
	if !regexp.MustCompile(`^[A-Z]{3}$`).MatchString(c.Currency) {
		return fmt.Errorf("invalid ORDERS_CURRENCY")
	}
	var err error
	c.ReservationTTL = orders.DefaultReservationTTL
	if raw := os.Getenv("ORDERS_RESERVATION_TTL"); raw != "" {
		c.ReservationTTL, err = time.ParseDuration(raw)
		if err != nil || c.ReservationTTL <= 0 {
			return fmt.Errorf("invalid ORDERS_RESERVATION_TTL")
		}
	}
	c.OrdersAccess, err = scope.Load(os.Getenv("ORDERS_ACCESS_FILE"))
	if err != nil {
		return err
	}
	c.PaymentsAccess, err = scope.Load(os.Getenv("ORDERS_PAYMENTS_ACCESS_FILE"))
	if err != nil {
		return err
	}
	c.CatalogAccess, err = scope.Load(os.Getenv("ORDERS_CATALOG_ACCESS_FILE"))
	if err != nil {
		return err
	}
	if c.OrdersAccess != nil || c.PaymentsAccess != nil || c.CatalogAccess != nil {
		if c.OrdersAccess == nil || c.PaymentsAccess == nil || c.CatalogAccess == nil ||
			len(c.OrdersAccess.Pairs()) != len(c.PaymentsAccess.Pairs()) || len(c.OrdersAccess.Pairs()) != len(c.CatalogAccess.Pairs()) {
			return fmt.Errorf("configure matching Orders, Catalog and Payments policies")
		}
		for _, pair := range c.OrdersAccess.Pairs() {
			if _, ok := c.CatalogAccess.Token(pair, "catalog.read"); !ok {
				return fmt.Errorf("missing grant for catalog.read")
			}
			for _, permission := range []string{"payments.methods", "payments.create", "payments.read", "payments.capture", "payments.void", "payments.refund"} {
				if _, ok := c.PaymentsAccess.Token(pair, permission); !ok {
					return fmt.Errorf("missing grant for %s", permission)
				}
			}
		}
		for _, endpoint := range []string{c.PaymentServiceURL, c.CatalogServiceURL} {
			u, err := url.Parse(endpoint)
			if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Scheme != "http" && u.Scheme != "https") {
				return fmt.Errorf("invalid downstream endpoint")
			}
			if strings.EqualFold(strings.TrimSpace(os.Getenv("ENV")), "production") && u.Scheme != "https" {
				return fmt.Errorf("downstream services require HTTPS in production")
			}
		}
		if c.KafkaTopic != "orders.events" {
			return fmt.Errorf("publish v2 orders only to orders.events")
		}
		return kafka.RequireMTLS()
	}
	if c.OrdersToken == "" || c.PaymentsToken == "" {
		return fmt.Errorf("ORDERS_SERVICE_TOKEN and PAYMENTS_SERVICE_TOKEN are required")
	}
	return nil
}

func (c *config) topics() []string {
	if c.OrdersAccess == nil {
		return []string{"inventory.events", "payments.events"}
	}
	topics := []string{"inventory.events"}
	for _, pair := range c.OrdersAccess.Pairs() {
		topics = append(topics, pair.Topic("payments.events"))
	}
	return topics
}

func loadConfig() *config {
	currency := strings.ToUpper(strings.TrimSpace(os.Getenv("ORDERS_CURRENCY")))
	if currency == "" {
		currency = "USD"
	}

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

	kafkaTopic := os.Getenv("KAFKA_TOPIC")
	if kafkaTopic == "" {
		kafkaTopic = defaultKafkaTopic
	}

	paymentServiceURL := os.Getenv("PAYMENT_SERVICE_URL")
	if paymentServiceURL == "" {
		paymentServiceURL = defaultPaymentServiceURL
	}

	catalogServiceURL := os.Getenv("CATALOG_SERVICE_URL")
	if catalogServiceURL == "" {
		catalogServiceURL = defaultCatalogServiceURL
	}

	logLevel := os.Getenv("LOG_LEVEL")
	if logLevel == "" {
		logLevel = defaultLogLevel
	}

	outboxBatchSize := defaultOutboxBatchSize
	if bs := os.Getenv("OUTBOX_BATCH_SIZE"); bs != "" {
		if n, err := fmt.Sscanf(bs, "%d", &outboxBatchSize); n != 1 || err != nil {
			outboxBatchSize = defaultOutboxBatchSize
		}
	}

	outboxInterval := defaultOutboxInterval
	if intervalStr := os.Getenv("OUTBOX_INTERVAL"); intervalStr != "" {
		if d, err := time.ParseDuration(intervalStr); err == nil {
			outboxInterval = d
		}
	}

	return &config{
		Currency:          currency,
		OrdersToken:       strings.TrimSpace(os.Getenv("ORDERS_SERVICE_TOKEN")),
		PaymentsToken:     strings.TrimSpace(os.Getenv("PAYMENTS_SERVICE_TOKEN")),
		Port:              port,
		DBURL:             dbURL,
		KafkaBrokers:      kafkaBrokers,
		KafkaGroupID:      kafkaGroupID,
		KafkaTopic:        kafkaTopic,
		PaymentServiceURL: paymentServiceURL,
		CatalogServiceURL: catalogServiceURL,
		LogLevel:          logLevel,
		OutboxBatchSize:   outboxBatchSize,
		OutboxInterval:    outboxInterval,
	}
}
