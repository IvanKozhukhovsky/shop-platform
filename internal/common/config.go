package common

import (
	"os"
	"strconv"
	"time"
)

// Config holds application configuration
type Config struct {
	Port              string
	DatabaseURL       string
	JWTSecret         string
	JWTRefreshSecret  string
	JWTExpiration     time.Duration
	RefreshExpiration time.Duration
	LogLevel          string
}

// LoadConfig loads configuration from environment variables
func LoadConfig() *Config {
	env := getEnv("ENV", "development")
	port := getEnv("PORT", "8081")
	databaseURL := getEnv("DATABASE_URL", "postgres://postgres:postgres@localhost:5433/shop?sslmode=disable&search_path=auth")
	jwtSecret := getEnv("JWT_SECRET", "dev-secret-key-change-in-production")
	jwtRefreshSecret := getEnv("JWT_REFRESH_SECRET", "dev-refresh-secret-key")

	// Validate secrets in production
	if env == "production" {
		if jwtSecret == "" || jwtSecret == "dev-secret-key-change-in-production" {
			panic("JWT_SECRET must be set to a secure value in production")
		}
		if jwtRefreshSecret == "" || jwtRefreshSecret == "dev-refresh-secret-key" {
			panic("JWT_REFRESH_SECRET must be set to a secure value in production")
		}
	}

	// JWT expiration: default 1 hour
	jwtExpMinutes := mustAtoiEnv("JWT_EXPIRATION_MINUTES", "60")
	jwtExpiration := time.Duration(jwtExpMinutes) * time.Minute

	// Refresh token expiration: default 7 days
	refreshExpDays := mustAtoiEnv("REFRESH_EXPIRATION_DAYS", "7")
	refreshExpiration := time.Duration(refreshExpDays) * 24 * time.Hour

	logLevel := getEnv("LOG_LEVEL", "info")

	return &Config{
		Port:              port,
		DatabaseURL:       databaseURL,
		JWTSecret:         jwtSecret,
		JWTRefreshSecret:  jwtRefreshSecret,
		JWTExpiration:     jwtExpiration,
		RefreshExpiration: refreshExpiration,
		LogLevel:          logLevel,
	}
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

func mustAtoiEnv(key, defaultValue string) int {
	value := getEnv(key, defaultValue)
	parsed, err := strconv.Atoi(value)
	if err != nil {
		panic("invalid integer value for " + key + ": " + value)
	}
	return parsed
}
