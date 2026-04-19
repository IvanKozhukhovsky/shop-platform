package dbpool

import (
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// ApplyEnvToConfig sets pool limits from environment when set (used by all services using pgxpool).
//
//	DB_POOL_MAX_CONNS (default unset = pgx default 4*GOMAXPROCS)
//	DB_POOL_MIN_CONNS
//	DB_POOL_MAX_CONN_IDLE_TIME (e.g. 30m, 1h)
//	DB_POOL_MAX_CONN_LIFETIME (e.g. 1h)
func ApplyEnvToConfig(cfg *pgxpool.Config) error {
	if v := os.Getenv("DB_POOL_MAX_CONNS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return fmt.Errorf("invalid DB_POOL_MAX_CONNS: %q", v)
		}
		cfg.MaxConns = int32(n)
	}
	if v := os.Getenv("DB_POOL_MIN_CONNS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return fmt.Errorf("invalid DB_POOL_MIN_CONNS: %q", v)
		}
		cfg.MinConns = int32(n)
	}
	if v := os.Getenv("DB_POOL_MAX_CONN_IDLE_TIME"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("invalid DB_POOL_MAX_CONN_IDLE_TIME: %w", err)
		}
		cfg.MaxConnIdleTime = d
	}
	if v := os.Getenv("DB_POOL_MAX_CONN_LIFETIME"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("invalid DB_POOL_MAX_CONN_LIFETIME: %w", err)
		}
		cfg.MaxConnLifetime = d
	}
	return nil
}
