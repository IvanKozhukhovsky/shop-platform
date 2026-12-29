package gateway

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"go.uber.org/zap"
)

var (
	ErrInvalidToken = errors.New("invalid token")
	ErrExpiredToken = errors.New("expired token")
)

type Claims struct {
	UserID uuid.UUID `json:"sub"`
	Role   string    `json:"role"`
	JTI    string    `json:"jti"`
	jwt.RegisteredClaims
}

type JWTValidator struct {
	secretKey []byte
	logger    *zap.Logger
}

func NewJWTValidator(secretKey string, logger *zap.Logger) *JWTValidator {
	return &JWTValidator{
		secretKey: []byte(secretKey),
		logger:    logger,
	}
}

func (v *JWTValidator) ValidateToken(tokenString string) (*Claims, error) {
	token, err := jwt.ParseWithClaims(tokenString, &Claims{}, func(token *jwt.Token) (interface{}, error) {
		return v.secretKey, nil
	}, jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}), jwt.WithExpirationRequired())

	if err != nil {
		if errors.Is(err, jwt.ErrTokenExpired) {
			return nil, ErrExpiredToken
		}
		return nil, ErrInvalidToken
	}

	claims, ok := token.Claims.(*Claims)
	if !ok || !token.Valid || claims.UserID == uuid.Nil || claims.Role == "" {
		return nil, ErrInvalidToken
	}

	return claims, nil
}

type subjectKey struct{}

// Middleware validates JWT access tokens for protected routes.
func (v *JWTValidator) Middleware() func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			authHeader := r.Header.Get("Authorization")
			if authHeader == "" || len(r.Header.Values("Authorization")) != 1 {
				v.respondUnauthorized(w, "Missing authorization header")
				return
			}

			parts := strings.Split(authHeader, " ")
			if len(parts) != 2 || parts[0] != "Bearer" {
				v.respondUnauthorized(w, "Invalid authorization header format")
				return
			}

			claims, err := v.ValidateToken(parts[1])
			if err != nil {
				v.logger.Debug("token validation failed", zap.Error(err), zap.String("path", r.URL.Path))
				v.respondUnauthorized(w, "Invalid or expired token")
				return
			}

			// Existing proxies consume trusted headers. Scoped routes instead use
			// the verified subject from context and build fresh service requests.
			r.Header.Set("X-User-ID", claims.UserID.String())
			r.Header.Set("X-User-Role", claims.Role)

			next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), subjectKey{}, claims.UserID)))
		})
	}
}

func (v *JWTValidator) respondUnauthorized(w http.ResponseWriter, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusUnauthorized)
	if _, err := w.Write([]byte(`{"error":"` + message + `"}`)); err != nil {
		v.logger.Warn("failed to write unauthorized response",
			zap.Error(err),
		)
	}
}
