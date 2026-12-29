package kafka

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/IBM/sarama"
)

// RequireMTLS is called at startup by services enabling the multi-store API.
// Plaintext is only supported on isolated development and test brokers.
func RequireMTLS() error {
	cfg, err := clientTLS()
	if err != nil {
		return err
	}
	if cfg == nil && strings.EqualFold(strings.TrimSpace(os.Getenv("ENV")), "production") {
		return errors.New("client certificates for Kafka required for Payments v2 in production")
	}
	return nil
}

func configureTLS(config *sarama.Config) error {
	tlsConfig, err := clientTLS()
	if err != nil {
		return err
	}
	config.Net.TLS.Enable = tlsConfig != nil
	config.Net.TLS.Config = tlsConfig
	return nil
}

func clientTLS() (*tls.Config, error) {
	ca := os.Getenv("KAFKA_TLS_CA_FILE")
	cert := os.Getenv("KAFKA_TLS_CERT_FILE")
	key := os.Getenv("KAFKA_TLS_KEY_FILE")
	if ca == "" && cert == "" && key == "" {
		return nil, nil
	}
	if ca == "" || cert == "" || key == "" {
		return nil, errors.New("set KAFKA_TLS_CA_FILE, KAFKA_TLS_CERT_FILE and KAFKA_TLS_KEY_FILE together")
	}
	// The CA bundle is a deployment setting, never a request parameter.
	bundle, err := os.ReadFile(filepath.Clean(ca))
	if err != nil {
		return nil, fmt.Errorf("read Kafka CA bundle: %w", err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(bundle) {
		return nil, errors.New("invalid Kafka CA bundle")
	}
	identity, err := tls.LoadX509KeyPair(cert, key)
	if err != nil {
		return nil, fmt.Errorf("load Kafka client identity: %w", err)
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS12,
		RootCAs:      roots,
		Certificates: []tls.Certificate{identity},
	}, nil // Sarama derives ServerName from each broker address.
}
