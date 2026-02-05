//go:build integration
// +build integration

package auth

import (
	"context"
	"testing"
	"time"

	"golang.org/x/crypto/bcrypt"
)

func TestService_Register(t *testing.T) {
	db, cleanup := setupTestDB(t)
	defer cleanup()

	repo := NewRepository(db)
	jwtService := NewJWTService("test-secret", "test-refresh-secret", time.Hour, 7*24*time.Hour)
	config := &Config{
		JWTSecret:         "test-secret",
		JWTRefreshSecret:  "test-refresh-secret",
		JWTExpiration:     time.Hour,
		RefreshExpiration: 7 * 24 * time.Hour,
	}
	service := NewService(repo, jwtService, config)
	ctx := context.Background()

	// Test successful registration
	req := &RegisterRequest{
		Email:    "newuser@example.com",
		Password: "password123",
		Role:     "customer",
	}

	resp, err := service.Register(ctx, req)
	if err != nil {
		t.Fatalf("Failed to register user: %v", err)
	}

	if resp.Email != req.Email {
		t.Errorf("Expected email %s, got %s", req.Email, resp.Email)
	}

	// Test duplicate email
	_, err = service.Register(ctx, req)
	if err != ErrUserExists {
		t.Errorf("Expected ErrUserExists, got %v", err)
	}
}

func TestService_Login(t *testing.T) {
	db, cleanup := setupTestDB(t)
	defer cleanup()

	repo := NewRepository(db)
	jwtService := NewJWTService("test-secret", "test-refresh-secret", time.Hour, 7*24*time.Hour)
	config := &Config{
		JWTSecret:         "test-secret",
		JWTRefreshSecret:  "test-refresh-secret",
		JWTExpiration:     time.Hour,
		RefreshExpiration: 7 * 24 * time.Hour,
	}
	service := NewService(repo, jwtService, config)
	ctx := context.Background()

	// Create a user first
	password := "password123"
	hash, _ := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	user, err := repo.CreateUser(ctx, "test@example.com", string(hash), "customer")
	if err != nil {
		t.Fatalf("Failed to create user: %v", err)
	}

	// Test successful login
	loginReq := &LoginRequest{
		Email:    "test@example.com",
		Password: password,
	}

	resp, err := service.Login(ctx, loginReq)
	if err != nil {
		t.Fatalf("Failed to login: %v", err)
	}

	if resp.AccessToken == "" {
		t.Error("Expected access token, got empty string")
	}

	if resp.RefreshToken == "" {
		t.Error("Expected refresh token, got empty string")
	}

	// Test invalid password
	invalidReq := &LoginRequest{
		Email:    "test@example.com",
		Password: "wrongpassword",
	}

	_, err = service.Login(ctx, invalidReq)
	if err != ErrInvalidPassword {
		t.Errorf("Expected ErrInvalidPassword, got %v", err)
	}

	// Test non-existent user
	nonExistentReq := &LoginRequest{
		Email:    "nonexistent@example.com",
		Password: "password123",
	}

	_, err = service.Login(ctx, nonExistentReq)
	if err != ErrInvalidPassword {
		t.Errorf("Expected ErrInvalidPassword, got %v", err)
	}
}

func TestService_Refresh(t *testing.T) {
	db, cleanup := setupTestDB(t)
	defer cleanup()

	repo := NewRepository(db)
	jwtService := NewJWTService("test-secret", "test-refresh-secret", time.Hour, 7*24*time.Hour)
	config := &Config{
		JWTSecret:         "test-secret",
		JWTRefreshSecret:  "test-refresh-secret",
		JWTExpiration:     time.Hour,
		RefreshExpiration: 7 * 24 * time.Hour,
	}
	service := NewService(repo, jwtService, config)
	ctx := context.Background()

	// Create a user and login
	password := "password123"
	hash, _ := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	user, err := repo.CreateUser(ctx, "test@example.com", string(hash), "customer")
	if err != nil {
		t.Fatalf("Failed to create user: %v", err)
	}

	loginResp, err := service.Login(ctx, &LoginRequest{
		Email:    "test@example.com",
		Password: password,
	})
	if err != nil {
		t.Fatalf("Failed to login: %v", err)
	}

	// Test successful refresh
	refreshReq := &RefreshRequest{
		RefreshToken: loginResp.RefreshToken,
	}

	refreshResp, err := service.Refresh(ctx, refreshReq)
	if err != nil {
		t.Fatalf("Failed to refresh token: %v", err)
	}

	if refreshResp.AccessToken == "" {
		t.Error("Expected access token, got empty string")
	}

	// Test invalid refresh token
	invalidReq := &RefreshRequest{
		RefreshToken: "invalid-token",
	}

	_, err = service.Refresh(ctx, invalidReq)
	if err != ErrInvalidRefreshToken {
		t.Errorf("Expected ErrInvalidRefreshToken, got %v", err)
	}
}

func TestService_GetMe(t *testing.T) {
	db, cleanup := setupTestDB(t)
	defer cleanup()

	repo := NewRepository(db)
	jwtService := NewJWTService("test-secret", "test-refresh-secret", time.Hour, 7*24*time.Hour)
	config := &Config{
		JWTSecret:         "test-secret",
		JWTRefreshSecret:  "test-refresh-secret",
		JWTExpiration:     time.Hour,
		RefreshExpiration: 7 * 24 * time.Hour,
	}
	service := NewService(repo, jwtService, config)
	ctx := context.Background()

	// Create a user
	password := "password123"
	hash, _ := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	user, err := repo.CreateUser(ctx, "test@example.com", string(hash), "customer")
	if err != nil {
		t.Fatalf("Failed to create user: %v", err)
	}

	// Test GetMe
	resp, err := service.GetMe(ctx, user.ID)
	if err != nil {
		t.Fatalf("Failed to get me: %v", err)
	}

	if resp.Email != user.Email {
		t.Errorf("Expected email %s, got %s", user.Email, resp.Email)
	}

	if resp.UserID != user.ID {
		t.Errorf("Expected user ID %s, got %s", user.ID, resp.UserID)
	}
}

