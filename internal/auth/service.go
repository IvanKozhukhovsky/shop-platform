package auth

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"time"

	"github.com/google/uuid"
	"golang.org/x/crypto/bcrypt"
)

var (
	ErrUserExists          = errors.New("user already exists")
	ErrInvalidPassword     = errors.New("invalid password")
	ErrInvalidRefreshToken = errors.New("invalid or expired refresh token")
)

// Service handles business logic for authentication
type Service struct {
	repo   *Repository
	jwt    *JWTService
	config *Config
}

// Config holds service configuration
type Config struct {
	JWTSecret         string
	JWTRefreshSecret  string
	JWTExpiration     time.Duration
	RefreshExpiration time.Duration
}

// NewService creates a new auth service
func NewService(repo *Repository, jwt *JWTService, config *Config) *Service {
	return &Service{
		repo:   repo,
		jwt:    jwt,
		config: config,
	}
}

// Register creates a new user
func (s *Service) Register(ctx context.Context, req *RegisterRequest) (*RegisterResponse, error) {
	// Validate email is not already taken
	existing, err := s.repo.GetUserByEmail(ctx, req.Email)
	if err != nil {
		return nil, err
	}
	if existing != nil {
		return nil, ErrUserExists
	}

	// Hash password
	hash, err := bcrypt.GenerateFromPassword([]byte(req.Password), bcrypt.DefaultCost)
	if err != nil {
		return nil, err
	}

	// Set default role
	role := req.Role
	if role == "" {
		role = "user" // Default role must match DB constraint: 'user' or 'admin'
	}

	// Create user
	user, err := s.repo.CreateUser(ctx, req.Email, string(hash), role)
	if err != nil {
		return nil, err
	}

	return &RegisterResponse{
		UserID: user.ID,
		Email:  user.Email,
		Role:   user.Role,
	}, nil
}

// Login authenticates a user and returns JWT tokens
func (s *Service) Login(ctx context.Context, req *LoginRequest) (*LoginResponse, error) {
	// Get user by email
	user, err := s.repo.GetUserByEmail(ctx, req.Email)
	if err != nil {
		return nil, err
	}
	if user == nil {
		return nil, ErrInvalidPassword
	}

	// Verify password
	err = bcrypt.CompareHashAndPassword([]byte(user.PassHash), []byte(req.Password))
	if err != nil {
		return nil, ErrInvalidPassword
	}

	// Generate access token
	accessToken, err := s.jwt.GenerateAccessToken(user.ID, user.Role)
	if err != nil {
		return nil, err
	}

	// Generate refresh token
	tokenID := uuid.New()
	refreshTokenStr, err := s.jwt.GenerateRefreshToken(user.ID, tokenID)
	if err != nil {
		return nil, err
	}

	// Hash refresh token for storage
	hash := sha256.Sum256([]byte(refreshTokenStr))
	tokenHash := hex.EncodeToString(hash[:])

	// Store refresh token in database (row id = JWT jti so Refresh can look it up)
	expAt := time.Now().Add(s.config.RefreshExpiration)
	_, err = s.repo.CreateRefreshToken(ctx, tokenID, user.ID, tokenHash, expAt)
	if err != nil {
		return nil, err
	}

	expiresIn := int(s.config.JWTExpiration.Seconds())

	return &LoginResponse{
		AccessToken:  accessToken,
		RefreshToken: refreshTokenStr,
		ExpiresIn:    expiresIn,
	}, nil
}

// Refresh generates new tokens from a refresh token
func (s *Service) Refresh(ctx context.Context, req *RefreshRequest) (*RefreshResponse, error) {
	// Validate refresh token
	claims, err := s.jwt.ValidateRefreshToken(req.RefreshToken)
	if err != nil {
		return nil, ErrInvalidRefreshToken
	}

	// Get refresh token from database
	tokenID, err := uuid.Parse(claims.JTI)
	if err != nil {
		return nil, ErrInvalidRefreshToken
	}

	refreshToken, err := s.repo.GetRefreshToken(ctx, tokenID)
	if err != nil {
		return nil, err
	}
	if refreshToken == nil || refreshToken.Revoked || refreshToken.ExpAt.Before(time.Now()) {
		return nil, ErrInvalidRefreshToken
	}

	// Get user
	user, err := s.repo.GetUserByID(ctx, claims.UserID)
	if err != nil {
		return nil, err
	}
	if user == nil {
		return nil, ErrInvalidRefreshToken
	}

	// Generate new access token
	accessToken, err := s.jwt.GenerateAccessToken(user.ID, user.Role)
	if err != nil {
		return nil, err
	}

	// Generate new refresh token
	newTokenID := uuid.New()
	refreshTokenStr, err := s.jwt.GenerateRefreshToken(user.ID, newTokenID)
	if err != nil {
		return nil, err
	}

	// Hash refresh token for storage
	hash := sha256.Sum256([]byte(refreshTokenStr))
	tokenHash := hex.EncodeToString(hash[:])

	// Store new refresh token (row id = JWT jti)
	expAt := time.Now().Add(s.config.RefreshExpiration)
	_, err = s.repo.CreateRefreshToken(ctx, newTokenID, user.ID, tokenHash, expAt)
	if err != nil {
		return nil, err
	}

	// Revoke old refresh token
	err = s.repo.RevokeRefreshToken(ctx, tokenID)
	if err != nil {
		// Best-effort revoke: не валим refresh, даже если revoke не удался.
		_ = err
	}

	expiresIn := int(s.config.JWTExpiration.Seconds())

	return &RefreshResponse{
		AccessToken:  accessToken,
		RefreshToken: refreshTokenStr,
		ExpiresIn:    expiresIn,
	}, nil
}

// GetMe returns current user information
func (s *Service) GetMe(ctx context.Context, userID uuid.UUID) (*MeResponse, error) {
	user, err := s.repo.GetUserByID(ctx, userID)
	if err != nil {
		return nil, err
	}
	if user == nil {
		return nil, ErrInvalidRefreshToken
	}

	return &MeResponse{
		UserID: user.ID,
		Email:  user.Email,
		Role:   user.Role,
	}, nil
}
