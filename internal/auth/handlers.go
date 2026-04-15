package auth

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"shop-platform/internal/common"
)

var (
	authLoginsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "auth_logins_total",
			Help: "Total number of login attempts",
		},
		[]string{"status"},
	)

	authFailedLoginsTotal = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "auth_failed_logins_total",
			Help: "Total number of failed login attempts",
		},
	)

	authRequestDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "auth_request_duration_seconds",
			Help:    "Authentication request duration in seconds",
			Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10},
		},
		[]string{"operation"},
	)
)

// Handler handles HTTP requests for authentication
type Handler struct {
	service *Service
	jwt     *JWTService
	logger  *slog.Logger
}

// NewHandler creates a new handler
func NewHandler(service *Service, jwt *JWTService, logger *slog.Logger) *Handler {
	return &Handler{
		service: service,
		jwt:     jwt,
		logger:  logger,
	}
}

// RegisterRoutes registers all auth routes
func (h *Handler) RegisterRoutes(r chi.Router) {
	r.Post("/auth/register", h.handleRegister)
	r.Post("/auth/login", h.handleLogin)
	r.Post("/auth/refresh", h.handleRefresh)
	r.Get("/auth/me", h.handleMe)
}

func (h *Handler) handleRegister(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	ctx := r.Context()
	tracer := otel.Tracer("auth-service")

	ctx, span := tracer.Start(ctx, "auth.register",
		trace.WithSpanKind(trace.SpanKindServer),
	)
	defer span.End()

	var req RegisterRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		h.respondError(w, http.StatusBadRequest, "Invalid request body", span)
		return
	}

	// Validate input
	if req.Email == "" || req.Password == "" {
		h.respondError(w, http.StatusBadRequest, "Email and password are required", span)
		return
	}

	if len(req.Password) < 8 {
		h.respondError(w, http.StatusBadRequest, "Password must be at least 8 characters", span)
		return
	}

	resp, err := h.service.Register(ctx, &req)
	if err != nil {
		if err == ErrUserExists {
			h.respondError(w, http.StatusBadRequest, "User already exists", span)
			return
		}
		h.logger.Error("Failed to register user", "error", err)
		h.respondError(w, http.StatusInternalServerError, "Internal server error", span)
		return
	}

	span.SetAttributes(
		attribute.String("user_id", resp.UserID.String()),
		attribute.String("email", resp.Email),
	)
	duration := time.Since(start).Seconds()
	authRequestDuration.WithLabelValues("register").Observe(duration)

	h.respondJSON(w, http.StatusCreated, resp)
}

func (h *Handler) handleLogin(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	ctx := r.Context()
	tracer := otel.Tracer("auth-service")

	ctx, span := tracer.Start(ctx, "auth.login",
		trace.WithSpanKind(trace.SpanKindServer),
	)
	defer span.End()

	var req LoginRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		h.respondError(w, http.StatusBadRequest, "Invalid request body", span)
		return
	}

	// Validate input
	if req.Email == "" || req.Password == "" {
		h.respondError(w, http.StatusBadRequest, "Email and password are required", span)
		return
	}

	span.SetAttributes(attribute.String("email", req.Email))

	resp, err := h.service.Login(ctx, &req)
	if err != nil {
		if err == ErrInvalidPassword {
			authFailedLoginsTotal.Inc()
			authLoginsTotal.WithLabelValues("failed").Inc()
			h.respondError(w, http.StatusUnauthorized, "Invalid credentials", span)
			return
		}
		h.logger.Error("Failed to login", "error", err, "email", req.Email)
		authLoginsTotal.WithLabelValues("error").Inc()
		h.respondError(w, http.StatusInternalServerError, "Internal server error", span)
		return
	}

	authLoginsTotal.WithLabelValues("success").Inc()
	duration := time.Since(start).Seconds()
	authRequestDuration.WithLabelValues("login").Observe(duration)

	// Calculate p95 for login operation
	span.SetAttributes(attribute.Float64("duration_seconds", duration))

	h.respondJSON(w, http.StatusOK, resp)
}

func (h *Handler) handleRefresh(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	ctx := r.Context()
	tracer := otel.Tracer("auth-service")

	ctx, span := tracer.Start(ctx, "auth.refresh",
		trace.WithSpanKind(trace.SpanKindServer),
	)
	defer span.End()

	var req RefreshRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		h.respondError(w, http.StatusBadRequest, "Invalid request body", span)
		return
	}

	if req.RefreshToken == "" {
		h.respondError(w, http.StatusBadRequest, "Refresh token is required", span)
		return
	}

	resp, err := h.service.Refresh(ctx, &req)
	if err != nil {
		if err == ErrInvalidRefreshToken {
			h.respondError(w, http.StatusUnauthorized, "Invalid or expired refresh token", span)
			return
		}
		h.logger.Error("Failed to refresh token", "error", err)
		h.respondError(w, http.StatusInternalServerError, "Internal server error", span)
		return
	}

	duration := time.Since(start).Seconds()
	authRequestDuration.WithLabelValues("refresh").Observe(duration)
	span.SetAttributes(attribute.Float64("duration_seconds", duration))

	h.respondJSON(w, http.StatusOK, resp)
}

func (h *Handler) handleMe(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	ctx := r.Context()
	tracer := otel.Tracer("auth-service")

	ctx, span := tracer.Start(ctx, "auth.me",
		trace.WithSpanKind(trace.SpanKindServer),
	)
	defer span.End()

	// Extract token from Authorization header
	authHeader := r.Header.Get("Authorization")
	if authHeader == "" {
		h.respondError(w, http.StatusUnauthorized, "Authorization header required", span)
		return
	}

	parts := strings.Split(authHeader, " ")
	if len(parts) != 2 || parts[0] != "Bearer" {
		h.respondError(w, http.StatusUnauthorized, "Invalid authorization header format", span)
		return
	}

	tokenString := parts[1]
	claims, err := h.jwt.ValidateAccessToken(tokenString)
	if err != nil {
		if err == ErrExpiredToken {
			h.respondError(w, http.StatusUnauthorized, "Token expired", span)
			return
		}
		h.respondError(w, http.StatusUnauthorized, "Invalid token", span)
		return
	}

	resp, err := h.service.GetMe(ctx, claims.UserID)
	if err != nil {
		if err == ErrInvalidRefreshToken {
			h.respondError(w, http.StatusUnauthorized, "Invalid token", span)
			return
		}
		h.logger.Error("Failed to get user info", "error", err)
		h.respondError(w, http.StatusInternalServerError, "Internal server error", span)
		return
	}

	span.SetAttributes(
		attribute.String("user_id", resp.UserID.String()),
		attribute.String("email", resp.Email),
	)
	duration := time.Since(start).Seconds()
	authRequestDuration.WithLabelValues("me").Observe(duration)

	h.respondJSON(w, http.StatusOK, resp)
}

func (h *Handler) respondJSON(w http.ResponseWriter, status int, data interface{}) {
	if err := common.EncodeJSON(w, status, data); err != nil {
		h.logger.Error("failed to encode response", "error", err)
	}
}

func (h *Handler) respondError(w http.ResponseWriter, status int, message string, span trace.Span) {
	if span != nil {
		span.SetAttributes(
			attribute.Int("http.status_code", status),
			attribute.String("error.message", message),
		)
		span.RecordError(nil)
	}
	h.respondJSON(w, status, ErrorResponse{Error: message})
}
