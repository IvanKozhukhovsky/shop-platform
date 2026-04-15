package retry

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"go.uber.org/zap"
)

// BackoffStrategy определяет стратегию задержки между попытками
type BackoffStrategy string

const (
	BackoffExponential BackoffStrategy = "exponential"
	BackoffLinear      BackoffStrategy = "linear"
	BackoffConstant    BackoffStrategy = "constant"
)

// Config конфигурация для ретраев
type Config struct {
	MaxAttempts        int
	InitialDelay       time.Duration
	MaxDelay           time.Duration
	Multiplier         float64 // для exponential backoff
	Strategy           BackoffStrategy
	RetryableErrors    []error // ошибки, при которых нужно повторять
	NonRetryableErrors []error // ошибки, при которых НЕ нужно повторять
	LogAttempts        bool
	Logger             *zap.Logger
}

// DefaultConfig возвращает конфигурацию по умолчанию
func DefaultConfig() Config {
	return Config{
		MaxAttempts:  3,
		InitialDelay: 100 * time.Millisecond,
		MaxDelay:     5 * time.Second,
		Multiplier:   2.0,
		Strategy:     BackoffExponential,
		LogAttempts:  true,
	}
}

// Retrier выполняет функцию с ретраями
type Retrier struct {
	config Config
}

// NewRetrier создает новый Retrier с заданной конфигурацией
func NewRetrier(config Config) *Retrier {
	return &Retrier{
		config: config,
	}
}

// Do выполняет функцию с ретраями
func (r *Retrier) Do(ctx context.Context, fn func() error) error {
	var lastErr error

	for attempt := 1; attempt <= r.config.MaxAttempts; attempt++ {
		// Проверяем контекст
		if ctx.Err() != nil {
			return fmt.Errorf("context cancelled: %w", ctx.Err())
		}

		// Выполняем функцию
		err := fn()
		if err == nil {
			if r.config.LogAttempts && r.config.Logger != nil {
				r.config.Logger.Info("operation succeeded",
					zap.Int("attempt", attempt),
					zap.Int("max_attempts", r.config.MaxAttempts),
				)
			}
			return nil
		}

		lastErr = err

		// Проверяем, нужно ли повторять
		if !r.shouldRetry(err) {
			if r.config.LogAttempts && r.config.Logger != nil {
				r.config.Logger.Warn("non-retryable error encountered",
					zap.Error(err),
					zap.Int("attempt", attempt),
				)
			}
			return err
		}

		// Если это последняя попытка, возвращаем ошибку
		if attempt == r.config.MaxAttempts {
			if r.config.LogAttempts && r.config.Logger != nil {
				r.config.Logger.Error("max attempts reached",
					zap.Error(err),
					zap.Int("attempt", attempt),
					zap.Int("max_attempts", r.config.MaxAttempts),
				)
			}
			return fmt.Errorf("max attempts (%d) reached: %w", r.config.MaxAttempts, err)
		}

		// Вычисляем задержку
		delay := r.calculateDelay(attempt)

		if r.config.LogAttempts && r.config.Logger != nil {
			r.config.Logger.Warn("retrying after error",
				zap.Error(err),
				zap.Int("attempt", attempt),
				zap.Int("max_attempts", r.config.MaxAttempts),
				zap.Duration("delay", delay),
			)
		}

		// Ждем перед следующей попыткой
		select {
		case <-ctx.Done():
			return fmt.Errorf("context cancelled during retry: %w", ctx.Err())
		case <-time.After(delay):
			// Продолжаем
		}
	}

	return fmt.Errorf("unexpected retry completion: %w", lastErr)
}

// shouldRetry проверяет, нужно ли повторять операцию при данной ошибке
func (r *Retrier) shouldRetry(err error) bool {
	// Проверяем non-retryable ошибки
	for _, nonRetryable := range r.config.NonRetryableErrors {
		if errors.Is(err, nonRetryable) {
			return false
		}
	}

	// Если задан список retryable ошибок, проверяем его
	if len(r.config.RetryableErrors) > 0 {
		for _, retryable := range r.config.RetryableErrors {
			if errors.Is(err, retryable) {
				return true
			}
		}
		return false
	}

	// По умолчанию повторяем все ошибки (кроме non-retryable)
	return true
}

// calculateDelay вычисляет задержку перед следующей попыткой
func (r *Retrier) calculateDelay(attempt int) time.Duration {
	var delay time.Duration

	switch r.config.Strategy {
	case BackoffExponential:
		// exponential: delay = initial * multiplier^(attempt-1)
		delay = time.Duration(float64(r.config.InitialDelay) * math.Pow(r.config.Multiplier, float64(attempt-1)))
	case BackoffLinear:
		// linear: delay = initial * attempt
		delay = r.config.InitialDelay * time.Duration(attempt)
	case BackoffConstant:
		// constant: delay = initial
		delay = r.config.InitialDelay
	default:
		delay = r.config.InitialDelay
	}

	// Ограничиваем максимальной задержкой
	if delay > r.config.MaxDelay {
		delay = r.config.MaxDelay
	}

	return delay
}

// DoWithResult выполняет функцию с ретраями и возвращает результат
func DoWithResult[T any](ctx context.Context, config Config, fn func() (T, error)) (T, error) {
	var zero T
	retrier := NewRetrier(config)
	var result T
	var resultErr error

	err := retrier.Do(ctx, func() error {
		result, resultErr = fn()
		return resultErr
	})

	if err != nil {
		return zero, err
	}

	return result, nil
}

// Common retryable errors
var (
	ErrTemporaryFailure = errors.New("temporary failure")
	ErrTimeout          = errors.New("timeout")
	ErrConnectionLost   = errors.New("connection lost")
)
