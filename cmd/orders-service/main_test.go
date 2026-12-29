package main

import "testing"

func TestPaymentConfig(t *testing.T) {
	t.Setenv("ORDERS_SERVICE_TOKEN", "")
	t.Setenv("PAYMENTS_SERVICE_TOKEN", "")
	t.Setenv("ORDERS_CURRENCY", "")
	if loadConfig().validate() == nil {
		t.Fatal("missing tokens accepted")
	}
	t.Setenv("ORDERS_SERVICE_TOKEN", "gateway")
	if loadConfig().validate() == nil {
		t.Fatal("missing payments token accepted")
	}
	t.Setenv("PAYMENTS_SERVICE_TOKEN", "payments")
	if cfg := loadConfig(); cfg.Currency != "USD" || cfg.validate() != nil {
		t.Fatal("invalid defaults")
	}
	t.Setenv("ORDERS_CURRENCY", "eu")
	if loadConfig().validate() == nil {
		t.Fatal("invalid currency accepted")
	}
}
