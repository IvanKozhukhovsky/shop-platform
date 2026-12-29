package gateway

import (
	"fmt"
	"net/url"
	"os"
	"strings"

	"shop-platform/internal/common/scope"
)

type Config struct {
	Port               string
	JWTSecret          string
	OrdersServiceToken string
	OrdersAccess       *scope.Policy
	LogLevel           string
	RateLimitRPS       int
	RateLimitBurst     int
	Services           ServiceEndpoints
}

type ServiceEndpoints struct {
	Auth          string
	Catalog       string
	Inventory     string
	Orders        string
	Payments      string
	Notifications string
	Reporting     string
}

const (
	defaultPort                  = "8080"
	defaultJWTSecret             = "dev-secret-key-change-in-production" // Must match auth-service default
	defaultLogLevel              = "info"
	defaultRateLimitRPS          = 100
	defaultRateLimitBurst        = 200
	defaultAuthEndpoint          = "http://localhost:8081"
	defaultCatalogEndpoint       = "http://localhost:8082"
	defaultInventoryEndpoint     = "http://localhost:8083"
	defaultOrdersEndpoint        = "http://localhost:8084"
	defaultPaymentsEndpoint      = "http://localhost:8085"
	defaultNotificationsEndpoint = "http://localhost:8086"
	defaultReportingEndpoint     = "http://localhost:8087"
)

func LoadConfig() *Config {
	env := os.Getenv("ENV")
	if env == "" {
		env = "development"
	}

	port := os.Getenv("PORT")
	if port == "" {
		port = defaultPort
	}

	jwtSecret := os.Getenv("JWT_SECRET")
	if jwtSecret == "" {
		jwtSecret = defaultJWTSecret
	}

	ordersToken := strings.TrimSpace(os.Getenv("ORDERS_SERVICE_TOKEN"))
	ordersURL := getEnvOrDefault("ORDERS_SERVICE_URL", defaultOrdersEndpoint)
	access, err := scope.Load(os.Getenv("GATEWAY_ORDERS_ACCESS_FILE"))
	if err != nil {
		panic(err)
	}
	if access != nil {
		if err := access.RequireUsers(); err != nil {
			panic(err)
		}
		ordersToken = ""
		endpoint, err := url.Parse(ordersURL)
		if err != nil || endpoint.Hostname() == "" || endpoint.User != nil || endpoint.RawQuery != "" ||
			endpoint.Fragment != "" || (endpoint.Scheme != "https" && (endpoint.Scheme != "http" || env == "production")) {
			panic("invalid scoped ORDERS_SERVICE_URL, production requires HTTPS")
		}
	}

	// Validate secrets in production
	if env == "production" {
		if strings.TrimSpace(jwtSecret) == "" || jwtSecret == defaultJWTSecret {
			panic("JWT_SECRET must be set to a secure value in production")
		}
		if ordersToken == "" && access == nil {
			panic("ORDERS_SERVICE_TOKEN must be set in production")
		}
	}

	logLevel := os.Getenv("LOG_LEVEL")
	if logLevel == "" {
		logLevel = defaultLogLevel
	}

	rateLimitRPS := defaultRateLimitRPS
	if rps := os.Getenv("RATE_LIMIT_RPS"); rps != "" {
		if parsed, err := parseInt(rps); err == nil && parsed > 0 {
			rateLimitRPS = parsed
		}
	}

	rateLimitBurst := defaultRateLimitBurst
	if burst := os.Getenv("RATE_LIMIT_BURST"); burst != "" {
		if parsed, err := parseInt(burst); err == nil && parsed > 0 {
			rateLimitBurst = parsed
		}
	}

	return &Config{
		Port:               port,
		JWTSecret:          jwtSecret,
		OrdersServiceToken: ordersToken,
		OrdersAccess:       access,
		LogLevel:           logLevel,
		RateLimitRPS:       rateLimitRPS,
		RateLimitBurst:     rateLimitBurst,
		Services: ServiceEndpoints{
			Auth:          getEnvOrDefault("AUTH_SERVICE_URL", defaultAuthEndpoint),
			Catalog:       getEnvOrDefault("CATALOG_SERVICE_URL", defaultCatalogEndpoint),
			Inventory:     getEnvOrDefault("INVENTORY_SERVICE_URL", defaultInventoryEndpoint),
			Orders:        ordersURL,
			Payments:      getEnvOrDefault("PAYMENTS_SERVICE_URL", defaultPaymentsEndpoint),
			Notifications: getEnvOrDefault("NOTIFICATION_SERVICE_URL", defaultNotificationsEndpoint),
			Reporting:     getEnvOrDefault("REPORTING_SERVICE_URL", defaultReportingEndpoint),
		},
	}
}

func getEnvOrDefault(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

func parseInt(s string) (int, error) {
	var result int
	_, err := fmt.Sscanf(s, "%d", &result)
	return result, err
}
