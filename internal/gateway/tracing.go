package gateway

import (
	"net/http"

	"github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"
)

// TracingMiddleware generates or preserves trace_id and ensures X-Request-ID exists
func TracingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Ensure X-Request-ID exists (chi middleware should add it, but ensure it)
		requestID := r.Header.Get("X-Request-ID")
		if requestID == "" {
			requestID = r.Header.Get(middleware.RequestIDHeader)
		}
		if requestID == "" {
			requestID = uuid.New().String()
		}
		r.Header.Set("X-Request-ID", requestID)
		w.Header().Set("X-Request-ID", requestID)

		// Generate or preserve trace_id for distributed tracing
		traceID := r.Header.Get("trace_id")
		if traceID == "" {
			traceID = uuid.New().String()
		}
		r.Header.Set("trace_id", traceID)
		w.Header().Set("trace_id", traceID)

		next.ServeHTTP(w, r)
	})
}

