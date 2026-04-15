package common

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"syscall"

	"go.uber.org/zap"
)

// WriteJSONBytes writes a pre-encoded JSON response body.
func WriteJSONBytes(w http.ResponseWriter, status int, body []byte) error {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, err := w.Write(body)
	return err
}

// EncodeJSON writes a JSON response using json.Encoder.
func EncodeJSON(w http.ResponseWriter, status int, data interface{}) error {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	return json.NewEncoder(w).Encode(data)
}

// CloseAndLog closes an io.Closer and logs any error.
func CloseAndLog(closer io.Closer, logger *zap.Logger, name string) {
	if closer == nil {
		return
	}
	if err := closer.Close(); err != nil && logger != nil {
		logger.Warn("failed to close resource", zap.String("resource", name), zap.Error(err))
	}
}

// SyncZapLogger syncs a zap logger and ignores common non-actionable sync errors.
func SyncZapLogger(logger *zap.Logger) {
	if logger == nil {
		return
	}
	if err := logger.Sync(); err != nil && !errors.Is(err, syscall.EINVAL) && !errors.Is(err, syscall.ENOTTY) {
		if _, writeErr := fmt.Fprintf(os.Stderr, "zap logger sync failed: %v\n", err); writeErr != nil {
			return
		}
	}
}
