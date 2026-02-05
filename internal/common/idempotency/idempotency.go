package idempotency

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

// Key представляет ключ идемпотентности
type Key struct {
	ID        uuid.UUID
	Key       string // исходный ключ
	KeyHash   string // SHA256 хеш ключа
	Response  []byte // закэшированный ответ
	Status    string // статус обработки
	CreatedAt time.Time
	ExpiresAt time.Time
}

// Store интерфейс для хранения ключей идемпотентности
type Store interface {
	Get(ctx context.Context, keyHash string) (*Key, error)
	Set(ctx context.Context, key *Key) error
	Delete(ctx context.Context, keyHash string) error
	CleanupExpired(ctx context.Context, olderThan time.Time) error
}

// PostgresStore реализация хранилища на PostgreSQL
type PostgresStore struct {
	pool *pgxpool.Pool
	log  *zap.Logger
}

// NewPostgresStore создает новое хранилище на PostgreSQL
func NewPostgresStore(pool *pgxpool.Pool, log *zap.Logger) *PostgresStore {
	return &PostgresStore{
		pool: pool,
		log:  log,
	}
}

// Get получает ключ идемпотентности по хешу
func (s *PostgresStore) Get(ctx context.Context, keyHash string) (*Key, error) {
	query := `
		SELECT id, key, key_hash, response, status, created_at, expires_at
		FROM idempotency_keys
		WHERE key_hash = $1 AND expires_at > NOW()
	`

	var k Key
	err := s.pool.QueryRow(ctx, query, keyHash).Scan(
		&k.ID,
		&k.Key,
		&k.KeyHash,
		&k.Response,
		&k.Status,
		&k.CreatedAt,
		&k.ExpiresAt,
	)

	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get idempotency key: %w", err)
	}

	return &k, nil
}

// Set сохраняет ключ идемпотентности
func (s *PostgresStore) Set(ctx context.Context, key *Key) error {
	query := `
		INSERT INTO idempotency_keys (id, key, key_hash, response, status, created_at, expires_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (key_hash) DO UPDATE
		SET response = EXCLUDED.response,
		    status = EXCLUDED.status,
		    expires_at = EXCLUDED.expires_at
	`

	_, err := s.pool.Exec(ctx, query,
		key.ID,
		key.Key,
		key.KeyHash,
		key.Response,
		key.Status,
		key.CreatedAt,
		key.ExpiresAt,
	)

	if err != nil {
		return fmt.Errorf("failed to set idempotency key: %w", err)
	}

	return nil
}

// Delete удаляет ключ идемпотентности
func (s *PostgresStore) Delete(ctx context.Context, keyHash string) error {
	query := `DELETE FROM idempotency_keys WHERE key_hash = $1`
	_, err := s.pool.Exec(ctx, query, keyHash)
	if err != nil {
		return fmt.Errorf("failed to delete idempotency key: %w", err)
	}
	return nil
}

// CleanupExpired удаляет истекшие ключи
func (s *PostgresStore) CleanupExpired(ctx context.Context, olderThan time.Time) error {
	query := `DELETE FROM idempotency_keys WHERE expires_at < $1`
	result, err := s.pool.Exec(ctx, query, olderThan)
	if err != nil {
		return fmt.Errorf("failed to cleanup expired keys: %w", err)
	}
	s.log.Info("cleaned up expired idempotency keys", zap.Int64("deleted", result.RowsAffected()))
	return nil
}

// HashKey создает SHA256 хеш ключа
func HashKey(key string) string {
	hash := sha256.Sum256([]byte(key))
	return hex.EncodeToString(hash[:])
}

// Handler обрабатывает запросы с проверкой идемпотентности
type Handler struct {
	store Store
	log   *zap.Logger
	ttl   time.Duration // время жизни ключа
}

// NewHandler создает новый обработчик идемпотентности
func NewHandler(store Store, log *zap.Logger, ttl time.Duration) *Handler {
	return &Handler{
		store: store,
		log:   log,
		ttl:   ttl,
	}
}

// Execute выполняет функцию с проверкой идемпотентности
func (h *Handler) Execute(ctx context.Context, key string, fn func() ([]byte, error)) ([]byte, error) {
	keyHash := HashKey(key)

	// Проверяем, есть ли уже результат
	existing, err := h.store.Get(ctx, keyHash)
	if err != nil {
		return nil, fmt.Errorf("failed to check idempotency: %w", err)
	}

	if existing != nil {
		h.log.Info("idempotent request detected", zap.String("key_hash", keyHash))
		if existing.Status == "completed" {
			return existing.Response, nil
		}
		// Если статус "processing", можно вернуть ошибку или подождать
		return nil, fmt.Errorf("request is still being processed")
	}

	// Выполняем функцию
	result, err := fn()
	status := "completed"
	if err != nil {
		status = "failed"
	}

	// Сохраняем результат
	idempotencyKey := &Key{
		ID:        uuid.New(),
		Key:       key,
		KeyHash:   keyHash,
		Response:  result,
		Status:    status,
		CreatedAt: time.Now(),
		ExpiresAt: time.Now().Add(h.ttl),
	}

	if saveErr := h.store.Set(ctx, idempotencyKey); saveErr != nil {
		h.log.Error("failed to save idempotency key", zap.Error(saveErr))
	}

	if err != nil {
		return nil, err
	}

	return result, nil
}

// GetIdempotencyKeyFromHeader извлекает ключ идемпотентности из заголовка
func GetIdempotencyKeyFromHeader(headerValue string) string {
	if headerValue == "" {
		return ""
	}
	// В реальном проекте можно добавить валидацию формата ключа
	return headerValue
}

