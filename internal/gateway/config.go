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
	InstrumentsAccess  *scope.Policy
	CatalogAccess      *scope.Policy
	InventoryAccess    *scope.Policy
	ReportingAccess    *scope.Policy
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
	env := strings.ToLower(strings.TrimSpace(os.Getenv("ENV")))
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
	services := ServiceEndpoints{
		Auth:          getEnvOrDefault("AUTH_SERVICE_URL", defaultAuthEndpoint),
		Catalog:       getEnvOrDefault("CATALOG_SERVICE_URL", defaultCatalogEndpoint),
		Inventory:     getEnvOrDefault("INVENTORY_SERVICE_URL", defaultInventoryEndpoint),
		Orders:        getEnvOrDefault("ORDERS_SERVICE_URL", defaultOrdersEndpoint),
		Payments:      getEnvOrDefault("PAYMENTS_SERVICE_URL", defaultPaymentsEndpoint),
		Notifications: getEnvOrDefault("NOTIFICATION_SERVICE_URL", defaultNotificationsEndpoint),
		Reporting:     getEnvOrDefault("REPORTING_SERVICE_URL", defaultReportingEndpoint),
	}
	access := loadUserPolicy(env, "GATEWAY_ORDERS_ACCESS_FILE", services.Orders)
	instruments := loadUserPolicy(env, "GATEWAY_INSTRUMENTS_ACCESS_FILE", services.Payments)
	catalog := loadUserPolicy(env, "GATEWAY_CATALOG_ACCESS_FILE", services.Catalog)
	inventory := loadUserPolicy(env, "GATEWAY_INVENTORY_ACCESS_FILE", services.Inventory)
	reporting := loadUserPolicy(env, "GATEWAY_REPORTING_ACCESS_FILE", services.Reporting)
	if access != nil {
		ordersToken = ""
	} else if catalog != nil || inventory != nil || reporting != nil || instruments != nil {
		panic("scoped services require GATEWAY_ORDERS_ACCESS_FILE")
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
		InstrumentsAccess:  instruments,
		LogLevel:           logLevel,
		RateLimitRPS:       rateLimitRPS,
		RateLimitBurst:     rateLimitBurst,
		CatalogAccess:      catalog, InventoryAccess: inventory, ReportingAccess: reporting,
		Services: services,
	}
}

func loadUserPolicy(env, name, target string) *scope.Policy {
	access, err := scope.Load(os.Getenv(name))
	if err != nil {
		panic(err)
	}
	if access == nil {
		return nil
	}
	if err := access.RequireUsers(); err != nil {
		panic(err)
	}
	endpoint, err := url.Parse(target)
	if err != nil || endpoint.Hostname() == "" || endpoint.User != nil || endpoint.RawQuery != "" ||
		endpoint.Fragment != "" || (endpoint.Scheme != "https" && (endpoint.Scheme != "http" || env == "production")) {
		panic("invalid scoped service endpoint, production requires HTTPS")
	}
	return access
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
