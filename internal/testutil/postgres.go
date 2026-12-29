//go:build integration

package testutil

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

// Postgres starts a disposable database and applies the real migrations in
// filename order. The first requested schema is the default for unqualified SQL.
func Postgres(t *testing.T, schemas ...string) *pgxpool.Pool {
	t.Helper()
	if len(schemas) == 0 {
		t.Fatal("at least one schema is required")
	}
	pool := EmptyPostgres(t, schemas[0])
	for _, schema := range schemas {
		Migrate(t, pool, schema, 0, 0)
	}
	return pool
}

// EmptyPostgres provides the same disposable instance for upgrade tests that
// must insert old-format records between groups of migrations.
func EmptyPostgres(t *testing.T, defaultSchema string) *pgxpool.Pool {
	t.Helper()
	SkipWithoutDocker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	container, err := postgres.Run(ctx, "postgres:16",
		postgres.WithDatabase("test"),
		postgres.WithUsername("test"),
		postgres.WithPassword("test"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").WithOccurrence(2).WithStartupTimeout(90*time.Second),
		),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := container.Terminate(context.Background()); err != nil {
			t.Errorf("terminate postgres: %v", err)
		}
	})
	dsn, err := container.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = pgx.Identifier{defaultSchema}.Sanitize() + ",public"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// Migrate applies versions (after, through] in order, with zero through meaning latest.
func Migrate(t *testing.T, pool *pgxpool.Pool, schema string, after, through int) {
	t.Helper()
	_, filename, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("cannot locate testutil source")
	}
	migrations := os.DirFS(filepath.Join(filepath.Dir(filename), "../../infra/sql"))
	if !fs.ValidPath(schema) || filepath.Base(schema) != schema {
		t.Fatalf("invalid schema name %q", schema)
	}
	files, err := fs.Glob(migrations, schema+"/*.up.sql")
	if err != nil || len(files) == 0 {
		t.Fatalf("find migrations for %s: %v", schema, err)
	}
	for _, file := range files {
		prefix, _, _ := strings.Cut(filepath.Base(file), "_")
		version, err := strconv.Atoi(prefix)
		if err != nil {
			t.Fatalf("migration version %s: %v", file, err)
		}
		if version <= after || (through != 0 && version > through) {
			continue
		}
		sql, err := fs.ReadFile(migrations, file)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(t.Context(), string(sql)); err != nil {
			t.Fatalf("apply %s: %v", file, err)
		}
	}
}
