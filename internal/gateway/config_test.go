package gateway

import "testing"

func TestProductionRequiresOrdersToken(t *testing.T) {
	t.Setenv("ENV", "production")
	t.Setenv("JWT_SECRET", "test")
	t.Setenv("ORDERS_SERVICE_TOKEN", "   ")
	defer func() {
		if recover() == nil {
			t.Fatal("accepted an empty ORDERS_SERVICE_TOKEN in production")
		}
	}()
	LoadConfig()
}
