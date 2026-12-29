// Command qr-simulator runs a single local test account. All secrets are
// read from files so they never occur in the command line or process list.
package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"

	"shop-platform/internal/qrsim"
)

func credential(path string) string {
	raw, err := os.ReadFile(path) // #nosec G304 -- path supplied by the local operator.
	if err != nil {
		log.Fatal("unreadable local simulator credential")
	}
	return strings.TrimSpace(string(raw))
}

func main() {
	var c qrsim.Config
	var address, connection, keyFile, webhookFile string
	flag.StringVar(&address, "listen", "127.0.0.1:9087", "loopback IP:port")
	flag.StringVar(&c.AccountID, "account", "", "local sim_ account")
	flag.StringVar(&connection, "connection", "", "connection UUID")
	flag.StringVar(&keyFile, "key-file", "", "local API credential file")
	flag.StringVar(&webhookFile, "webhook-file", "", "local webhook credential file")
	flag.StringVar(&c.WebhookURL, "webhook-url", "", "Payments loopback webhook, empty disables delivery")
	flag.StringVar(&c.StateFile, "state", "", "single-process JSON state file")
	flag.DurationVar(&c.TTL, "ttl", 5*time.Minute, "QR lifetime")
	flag.Parse()
	id, err := uuid.Parse(connection)
	if err != nil || !qrsim.Loopback(address) || c.TTL <= 0 || flag.NArg() != 0 {
		log.Fatal("invalid simulator parameters")
	}
	c.ConnectionID = id
	c.APIKey = credential(keyFile)
	c.WebhookSecret = credential(webhookFile)
	s, err := qrsim.New(c)
	if err != nil {
		log.Fatal("QR simulator could not initialize, check configuration and state")
	}
	server := http.Server{Addr: address, Handler: s, ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 15 * time.Second}
	go s.RunExpiry(context.Background())
	log.Print("QR simulator running locally at ", address)
	if err := server.ListenAndServe(); err != nil {
		log.Fatal("QR simulator stopped")
	}
}
