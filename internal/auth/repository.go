package auth

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Repository handles database operations for auth
type Repository struct {
	db *pgxpool.Pool
}

// NewRepository creates a new repository
func NewRepository(db *pgxpool.Pool) *Repository {
	return &Repository{db: db}
}

// CreateUser creates a new user
func (r *Repository) CreateUser(ctx context.Context, email, passHash, role string) (*User, error) {
	var user User
	err := r.db.QueryRow(ctx,
		`INSERT INTO auth.users (email, pass_hash, role) 
		 VALUES ($1, $2, $3) 
		 RETURNING id, email, pass_hash, role, created_at`,
		email, passHash, role,
	).Scan(&user.ID, &user.Email, &user.PassHash, &user.Role, &user.CreatedAt)
	if err != nil {
		return nil, err
	}
	return &user, nil
}

// GetUserByEmail retrieves a user by email
func (r *Repository) GetUserByEmail(ctx context.Context, email string) (*User, error) {
	var user User
	err := r.db.QueryRow(ctx,
		`SELECT id, email, pass_hash, role, created_at 
		 FROM auth.users 
		 WHERE email = $1`,
		email,
	).Scan(&user.ID, &user.Email, &user.PassHash, &user.Role, &user.CreatedAt)
	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	return &user, nil
}

// GetUserByID retrieves a user by ID
func (r *Repository) GetUserByID(ctx context.Context, id uuid.UUID) (*User, error) {
	var user User
	err := r.db.QueryRow(ctx,
		`SELECT id, email, pass_hash, role, created_at 
		 FROM auth.users 
		 WHERE id = $1`,
		id,
	).Scan(&user.ID, &user.Email, &user.PassHash, &user.Role, &user.CreatedAt)
	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	return &user, nil
}

// CreateRefreshToken creates a new refresh token. id must match the JWT jti claim used on the wire.
func (r *Repository) CreateRefreshToken(ctx context.Context, id, userID uuid.UUID, tokenHash string, expAt time.Time) (*RefreshToken, error) {
	var token RefreshToken
	err := r.db.QueryRow(ctx,
		`INSERT INTO auth.refresh_tokens (id, user_id, token_hash, exp_at)
		 VALUES ($1, $2, $3, $4)
		 RETURNING id, user_id, exp_at, revoked, created_at`,
		id, userID, tokenHash, expAt,
	).Scan(&token.ID, &token.UserID, &token.ExpAt, &token.Revoked, &token.CreatedAt)
	if err != nil {
		return nil, err
	}
	return &token, nil
}

// GetRefreshToken retrieves a refresh token by ID
func (r *Repository) GetRefreshToken(ctx context.Context, tokenID uuid.UUID) (*RefreshToken, error) {
	var token RefreshToken
	err := r.db.QueryRow(ctx,
		`SELECT id, user_id, exp_at, revoked, created_at 
		 FROM auth.refresh_tokens 
		 WHERE id = $1`,
		tokenID,
	).Scan(&token.ID, &token.UserID, &token.ExpAt, &token.Revoked, &token.CreatedAt)
	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	return &token, nil
}

// RevokeRefreshToken revokes a refresh token
func (r *Repository) RevokeRefreshToken(ctx context.Context, tokenID uuid.UUID) error {
	_, err := r.db.Exec(ctx,
		`UPDATE auth.refresh_tokens 
		 SET revoked = TRUE 
		 WHERE id = $1`,
		tokenID,
	)
	return err
}

// RevokeUserRefreshTokens revokes all refresh tokens for a user
func (r *Repository) RevokeUserRefreshTokens(ctx context.Context, userID uuid.UUID) error {
	_, err := r.db.Exec(ctx,
		`UPDATE auth.refresh_tokens 
		 SET revoked = TRUE 
		 WHERE user_id = $1 AND revoked = FALSE`,
		userID,
	)
	return err
}
