package dbpool

import (
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func parseInt32Env(name, raw string) (int32, error) {
	v, err := strconv.ParseInt(raw, 10, 32)
	if err != nil {
		return 0, fmt.Errorf("invalid %s: %q: %w", name, raw, err)
	}
	if v < 0 {
		return 0, fmt.Errorf("invalid %s: %q (must be non-negative)", name, raw)
	}
	return int32(v), nil
}

// ApplyEnvToConfig sets pool limits from environment when set (used by all services using pgxpool).
//
//	DB_POOL_MAX_CONNS (default unset = pgx default 4*GOMAXPROCS)
//	DB_POOL_MIN_CONNS
//	DB_POOL_MAX_CONN_IDLE_TIME (e.g. 30m, 1h)
//	DB_POOL_MAX_CONN_LIFETIME (e.g. 1h)
func ApplyEnvToConfig(cfg *pgxpool.Config) error {
	if v := os.Getenv("DB_POOL_MAX_CONNS"); v != "" {
		n, err := parseInt32Env("DB_POOL_MAX_CONNS", v)
		if err != nil {
			return err
		}
		cfg.MaxConns = n
	}
	if v := os.Getenv("DB_POOL_MIN_CONNS"); v != "" {
		n, err := parseInt32Env("DB_POOL_MIN_CONNS", v)
		if err != nil {
			return err
		}
		cfg.MinConns = n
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
