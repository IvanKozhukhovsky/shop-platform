package gateway

import (
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"

	"github.com/go-chi/chi/v5/middleware"
	"go.uber.org/zap"
)

type Proxy struct {
	target *url.URL
	proxy  *httputil.ReverseProxy
	logger *zap.Logger
}

func NewProxy(targetURL string, logger *zap.Logger) (*Proxy, error) {
	target, err := url.Parse(targetURL)
	if err != nil {
		return nil, err
	}

	proxy := httputil.NewSingleHostReverseProxy(target)
	
	// Modify request
	originalDirector := proxy.Director
	proxy.Director = func(req *http.Request) {
		originalDirector(req)
		
		// Preserve original host header if needed
		req.Host = target.Host
		
		// Preserve X-Request-ID and trace_id
		requestID := req.Header.Get("X-Request-ID")
		if requestID == "" {
			requestID = req.Header.Get(middleware.RequestIDHeader)
		}
		if requestID != "" {
			req.Header.Set("X-Request-ID", requestID)
		}

		traceID := req.Header.Get("trace_id")
		if traceID != "" {
			req.Header.Set("trace_id", traceID)
		}

		logger.Debug("proxying request",
			zap.String("target", target.String()),
			zap.String("path", req.URL.Path),
			zap.String("method", req.Method),
			zap.String("request_id", requestID),
			zap.String("trace_id", traceID),
		)
	}

	// Error handling
	proxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		logger.Error("proxy error",
			zap.String("target", target.String()),
			zap.String("path", r.URL.Path),
			zap.Error(err),
		)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadGateway)
		if _, wErr := w.Write([]byte(`{"error":"Bad gateway"}`)); wErr != nil {
			logger.Warn("failed to write bad gateway response",
				zap.Error(wErr),
			)
		}
	}

	return &Proxy{
		target: target,
		proxy:  proxy,
		logger: logger,
	}, nil
}

func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p.proxy.ServeHTTP(w, r)
}

// RoutePrefix strips the prefix from the request path before proxying
func (p *Proxy) RoutePrefix(prefix string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// Strip the prefix from the path
		r.URL.Path = strings.TrimPrefix(r.URL.Path, prefix)
		if !strings.HasPrefix(r.URL.Path, "/") {
			r.URL.Path = "/" + r.URL.Path
		}
		p.ServeHTTP(w, r)
	}
}

