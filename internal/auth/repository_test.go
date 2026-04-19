//go:build integration
// +build integration

package auth

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	"shop-platform/internal/testutil"
)

func setupTestDB(t *testing.T) (*pgxpool.Pool, func()) {
	testutil.SkipWithoutDocker(t)
	ctx := context.Background()

	pgContainer, err := postgres.RunContainer(ctx,
		testcontainers.WithImage("postgres:16-alpine"),
		postgres.WithDatabase("testdb"),
		postgres.WithUsername("postgres"),
		postgres.WithPassword("postgres"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).WithStartupTimeout(30*time.Second)),
	)
	if err != nil {
		t.Fatalf("Failed to start postgres container: %v", err)
	}

	connStr, err := pgContainer.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatalf("Failed to get connection string: %v", err)
	}

	// Create schema and tables
	db, err := pgxpool.New(ctx, connStr)
	if err != nil {
		t.Fatalf("Failed to connect to database: %v", err)
	}

	// Create schema
	_, err = db.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS auth`)
	if err != nil {
		t.Fatalf("Failed to create schema: %v", err)
	}

	// Create tables
	_, err = db.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS auth.users (
			id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
			email TEXT NOT NULL UNIQUE,
			pass_hash TEXT NOT NULL,
			role TEXT NOT NULL DEFAULT 'customer',
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		);
		
		CREATE TABLE IF NOT EXISTS auth.refresh_tokens (
			id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
			user_id UUID NOT NULL REFERENCES auth.users(id) ON DELETE CASCADE,
			token_hash TEXT NOT NULL,
			exp_at TIMESTAMPTZ NOT NULL,
			revoked BOOLEAN NOT NULL DEFAULT FALSE,
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		);
	`)
	if err != nil {
		t.Fatalf("Failed to create tables: %v", err)
	}

	cleanup := func() {
		db.Close()
		if err := pgContainer.Terminate(ctx); err != nil {
			t.Logf("Failed to terminate container: %v", err)
		}
	}

	return db, cleanup
}

func TestRepository_CreateUser(t *testing.T) {
	db, cleanup := setupTestDB(t)
	defer cleanup()

	repo := NewRepository(db)
	ctx := context.Background()

	user, err := repo.CreateUser(ctx, "test@example.com", "hashedpassword", "customer")
	if err != nil {
		t.Fatalf("Failed to create user: %v", err)
	}

	if user.Email != "test@example.com" {
		t.Errorf("Expected email test@example.com, got %s", user.Email)
	}

	if user.Role != "customer" {
		t.Errorf("Expected role customer, got %s", user.Role)
	}

	if user.ID == uuid.Nil {
		t.Error("Expected non-nil user ID")
	}
}

func TestRepository_GetUserByEmail(t *testing.T) {
	db, cleanup := setupTestDB(t)
	defer cleanup()

	repo := NewRepository(db)
	ctx := context.Background()

	// Create a user first
	createdUser, err := repo.CreateUser(ctx, "test@example.com", "hashedpassword", "customer")
	if err != nil {
		t.Fatalf("Failed to create user: %v", err)
	}

	// Retrieve user
	user, err := repo.GetUserByEmail(ctx, "test@example.com")
	if err != nil {
		t.Fatalf("Failed to get user: %v", err)
	}

	if user == nil {
		t.Fatal("Expected user, got nil")
	}

	if user.ID != createdUser.ID {
		t.Errorf("Expected user ID %s, got %s", createdUser.ID, user.ID)
	}

	// Test non-existent user
	nonExistent, err := repo.GetUserByEmail(ctx, "nonexistent@example.com")
	if err != nil {
		t.Fatalf("Failed to get non-existent user: %v", err)
	}

	if nonExistent != nil {
		t.Error("Expected nil for non-existent user")
	}
}

func TestRepository_CreateRefreshToken(t *testing.T) {
	db, cleanup := setupTestDB(t)
	defer cleanup()

	repo := NewRepository(db)
	ctx := context.Background()

	// Create a user first
	user, err := repo.CreateUser(ctx, "test@example.com", "hashedpassword", "customer")
	if err != nil {
		t.Fatalf("Failed to create user: %v", err)
	}

	// Create refresh token
	expAt := time.Now().Add(7 * 24 * time.Hour)
	tokenID := uuid.New()
	token, err := repo.CreateRefreshToken(ctx, tokenID, user.ID, "integration-test-token-hash", expAt)
	if err != nil {
		t.Fatalf("Failed to create refresh token: %v", err)
	}

	if token.UserID != user.ID {
		t.Errorf("Expected user ID %s, got %s", user.ID, token.UserID)
	}

	if token.ID != tokenID {
		t.Errorf("Expected token ID %s, got %s", tokenID, token.ID)
	}

	if token.Revoked {
		t.Error("Expected token to not be revoked")
	}

	if token.ID == uuid.Nil {
		t.Error("Expected non-nil token ID")
	}
}

func TestRepository_RevokeRefreshToken(t *testing.T) {
	db, cleanup := setupTestDB(t)
	defer cleanup()

	repo := NewRepository(db)
	ctx := context.Background()

	// Create a user and token
	user, err := repo.CreateUser(ctx, "test@example.com", "hashedpassword", "customer")
	if err != nil {
		t.Fatalf("Failed to create user: %v", err)
	}

	expAt := time.Now().Add(7 * 24 * time.Hour)
	tokenID := uuid.New()
	token, err := repo.CreateRefreshToken(ctx, tokenID, user.ID, "integration-test-token-hash-2", expAt)
	if err != nil {
		t.Fatalf("Failed to create refresh token: %v", err)
	}

	// Revoke token
	err = repo.RevokeRefreshToken(ctx, token.ID)
	if err != nil {
		t.Fatalf("Failed to revoke token: %v", err)
	}

	// Verify token is revoked
	revokedToken, err := repo.GetRefreshToken(ctx, token.ID)
	if err != nil {
		t.Fatalf("Failed to get revoked token: %v", err)
	}

	if !revokedToken.Revoked {
		t.Error("Expected token to be revoked")
	}
}
