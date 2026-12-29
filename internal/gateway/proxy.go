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
	return newProxy(targetURL, logger, nil)
}

// NewOrdersProxy forwards the identity set by JWT middleware on protected routes.
func NewOrdersProxy(targetURL, token string, logger *zap.Logger) (*Proxy, error) {
	return newProxy(targetURL, logger, func(r *httputil.ProxyRequest) {
		r.Out.Header.Set("X-User-ID", r.In.Header.Get("X-User-ID"))
		r.Out.Header.Set("X-User-Role", r.In.Header.Get("X-User-Role"))
		r.Out.Header.Del("Authorization")
		r.Out.Header.Del("Cookie")
		if token != "" {
			r.Out.Header.Set("X-Service-Token", token)
		}
	})
}

// NewStripeWebhookProxy forwards only the signed payload and its protocol headers.
func NewStripeWebhookProxy(targetURL string, logger *zap.Logger) (*Proxy, error) {
	return newProxy(targetURL, logger, func(r *httputil.ProxyRequest) {
		r.Out.Header = make(http.Header)
		for _, name := range []string{"Content-Type", "Stripe-Signature"} {
			for _, value := range r.In.Header.Values(name) {
				r.Out.Header.Add(name, value)
			}
		}
		r.Out.Trailer = nil
		r.Out.URL.RawQuery = ""
	})
}

func newProxy(targetURL string, logger *zap.Logger, rewrite func(*httputil.ProxyRequest)) (*Proxy, error) {
	target, err := url.Parse(targetURL)
	if err != nil {
		return nil, err
	}

	// Rewrite runs after removing hop-by-hop headers, so a caller cannot
	// suppress a trusted header by naming it in the Connection header.
	proxy := &httputil.ReverseProxy{}
	proxy.Rewrite = func(r *httputil.ProxyRequest) {
		r.SetURL(target)
		r.SetXForwarded()
		req := r.Out
		req.Header.Del("X-Service-Token")
		req.Header.Del("X-Application-ID")
		req.Header.Del("X-Shop-ID")
		if rewrite != nil {
			rewrite(r)
		}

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
