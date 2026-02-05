package circuitbreaker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.uber.org/zap"
)

// State состояние circuit breaker
type State string

const (
	StateClosed   State = "closed"   // нормальная работа
	StateOpen     State = "open"     // разомкнут, запросы блокируются
	StateHalfOpen State = "halfopen" // проверка восстановления
)

// Config конфигурация circuit breaker
type Config struct {
	FailureThreshold    int           // порог ошибок для открытия
	SuccessThreshold    int           // порог успешных запросов для закрытия (из half-open)
	Timeout             time.Duration // время ожидания в состоянии open перед переходом в half-open
	MinRequests         int           // минимальное количество запросов для оценки состояния
	ErrorRateThreshold  float64       // порог процента ошибок (0.0 - 1.0)
	Logger              *zap.Logger
}

// DefaultConfig возвращает конфигурацию по умолчанию
func DefaultConfig() Config {
	return Config{
		FailureThreshold:   5,
		SuccessThreshold:   2,
		Timeout:            30 * time.Second,
		MinRequests:        10,
		ErrorRateThreshold: 0.5, // 50%
	}
}

// CircuitBreaker реализует паттерн circuit breaker
type CircuitBreaker struct {
	config         Config
	state          State
	failures       int
	successes      int
	requests       int
	lastFailureTime time.Time
	mu             sync.RWMutex
}

// NewCircuitBreaker создает новый circuit breaker
func NewCircuitBreaker(config Config) *CircuitBreaker {
	return &CircuitBreaker{
		config: config,
		state:  StateClosed,
	}
}

// Execute выполняет функцию через circuit breaker
func (cb *CircuitBreaker) Execute(ctx context.Context, fn func() error) error {
	// Проверяем состояние перед выполнением
	if err := cb.beforeExecute(); err != nil {
		return err
	}

	// Выполняем функцию
	err := fn()

	// Обновляем состояние после выполнения
	cb.afterExecute(err == nil)

	if err != nil {
		return fmt.Errorf("circuit breaker execution failed: %w", err)
	}

	return nil
}

// ExecuteWithResult выполняет функцию через circuit breaker и возвращает результат
func ExecuteWithResult[T any](cb *CircuitBreaker, ctx context.Context, fn func() (T, error)) (T, error) {
	var zero T

	// Проверяем состояние перед выполнением
	if err := cb.beforeExecute(); err != nil {
		return zero, err
	}

	// Выполняем функцию
	result, err := fn()

	// Обновляем состояние после выполнения
	cb.afterExecute(err == nil)

	if err != nil {
		return zero, fmt.Errorf("circuit breaker execution failed: %w", err)
	}

	return result, nil
}

// beforeExecute проверяет состояние перед выполнением
func (cb *CircuitBreaker) beforeExecute() error {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	state := cb.state

	switch state {
	case StateOpen:
		// Проверяем, прошло ли достаточно времени для перехода в half-open
		if time.Since(cb.lastFailureTime) >= cb.config.Timeout {
			cb.state = StateHalfOpen
			cb.successes = 0
			cb.failures = 0
			if cb.config.Logger != nil {
				cb.config.Logger.Info("circuit breaker transitioning to half-open")
			}
			return nil
		}
		// Circuit breaker открыт, блокируем запросы
		return errors.New("circuit breaker is open")

	case StateHalfOpen:
		// В half-open разрешаем пробные запросы
		return nil

	case StateClosed:
		// В закрытом состоянии разрешаем все запросы
		return nil

	default:
		return fmt.Errorf("unknown circuit breaker state: %s", state)
	}
}

// afterExecute обновляет состояние после выполнения
func (cb *CircuitBreaker) afterExecute(success bool) {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	cb.requests++

	switch cb.state {
	case StateHalfOpen:
		if success {
			cb.successes++
			if cb.successes >= cb.config.SuccessThreshold {
				// Успешно восстановились, переходим в closed
				cb.state = StateClosed
				cb.successes = 0
				cb.failures = 0
				if cb.config.Logger != nil {
					cb.config.Logger.Info("circuit breaker closed after successful recovery")
				}
			}
		} else {
			// Неудача в half-open, возвращаемся в open
			cb.state = StateOpen
			cb.lastFailureTime = time.Now()
			cb.failures = 0
			cb.successes = 0
			if cb.config.Logger != nil {
				cb.config.Logger.Warn("circuit breaker reopened after half-open failure")
			}
		}

	case StateClosed:
		if !success {
			cb.failures++
			cb.lastFailureTime = time.Now()

			// Проверяем, достигли ли мы порога ошибок
			if cb.failures >= cb.config.FailureThreshold {
				// Также проверяем процент ошибок, если достаточно запросов
				if cb.requests >= cb.config.MinRequests {
					errorRate := float64(cb.failures) / float64(cb.requests)
					if errorRate >= cb.config.ErrorRateThreshold {
						cb.state = StateOpen
						if cb.config.Logger != nil {
							cb.config.Logger.Error("circuit breaker opened due to high error rate",
								zap.Float64("error_rate", errorRate),
								zap.Int("failures", cb.failures),
								zap.Int("requests", cb.requests),
							)
						}
					}
				} else if cb.failures >= cb.config.FailureThreshold {
					// Открываем по абсолютному числу ошибок
					cb.state = StateOpen
					if cb.config.Logger != nil {
						cb.config.Logger.Error("circuit breaker opened due to failure threshold",
							zap.Int("failures", cb.failures),
						)
					}
				}
			}
		} else {
			// Сбрасываем счетчик ошибок при успешном запросе
			// Можно реализовать sliding window вместо простого сброса
			if cb.requests%cb.config.MinRequests == 0 {
				// Периодически сбрасываем счетчики для sliding window эффекта
				errorRate := float64(cb.failures) / float64(cb.config.MinRequests)
				if errorRate < cb.config.ErrorRateThreshold/2 {
					cb.failures = 0
				}
			}
		}
	}
}

// GetState возвращает текущее состояние circuit breaker
func (cb *CircuitBreaker) GetState() State {
	cb.mu.RLock()
	defer cb.mu.RUnlock()
	return cb.state
}

// Reset сбрасывает состояние circuit breaker в closed
func (cb *CircuitBreaker) Reset() {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.state = StateClosed
	cb.failures = 0
	cb.successes = 0
	cb.requests = 0
	if cb.config.Logger != nil {
		cb.config.Logger.Info("circuit breaker manually reset")
	}
}

// GetStats возвращает статистику circuit breaker
func (cb *CircuitBreaker) GetStats() Stats {
	cb.mu.RLock()
	defer cb.mu.RUnlock()
	return Stats{
		State:    cb.state,
		Failures: cb.failures,
		Successes: cb.successes,
		Requests: cb.requests,
	}
}

// Stats статистика circuit breaker
type Stats struct {
	State     State
	Failures  int
	Successes int
	Requests  int
}



