package kafka

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/IBM/sarama"
)

func TestKafkaMTLS(t *testing.T) {
	for _, name := range []string{"KAFKA_TLS_CA_FILE", "KAFKA_TLS_CERT_FILE", "KAFKA_TLS_KEY_FILE"} {
		t.Setenv(name, "")
	}
	config := sarama.NewConfig()
	t.Setenv("ENV", "test")
	if RequireMTLS() != nil || configureTLS(config) != nil || config.Net.TLS.Enable {
		t.Fatal("isolated test broker should allow plaintext")
	}
	t.Setenv("ENV", "production")
	if RequireMTLS() == nil {
		t.Fatal("production v2 broker allowed plaintext")
	}

	dir := t.TempDir()
	cert, key := filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	t.Setenv("KAFKA_TLS_CA_FILE", cert)
	if configureTLS(config) == nil {
		t.Fatal("partial credentials must fail closed")
	}
	t.Setenv("KAFKA_TLS_CERT_FILE", cert)
	t.Setenv("KAFKA_TLS_KEY_FILE", key)
	if RequireMTLS() == nil {
		t.Fatal("missing files accepted")
	}

	// Reuse the standard library's test certificate only in this test.
	server := httptest.NewTLSServer(nil)
	defer server.Close()
	identity := server.TLS.Certificates[0]
	der, err := x509.MarshalPKCS8PrivateKey(identity.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cert, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: identity.Certificate[0]}), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(key, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0600); err != nil {
		t.Fatal(err)
	}
	if err := RequireMTLS(); err != nil {
		t.Fatal(err)
	}
	if err := configureTLS(config); err != nil {
		t.Fatal(err)
	}
	tc := config.Net.TLS.Config
	if !config.Net.TLS.Enable || tc.InsecureSkipVerify || tc.RootCAs == nil ||
		len(tc.Certificates) != 1 || tc.MinVersion < tls.VersionTLS12 {
		t.Fatal("incomplete mTLS configuration")
	}
	t.Setenv("KAFKA_TLS_CA_FILE", key)
	if RequireMTLS() == nil {
		t.Fatal("invalid CA bundle accepted")
	}
}
