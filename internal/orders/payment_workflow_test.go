package orders

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
	"go.uber.org/zap"
)

func pendingOrder() *Order {
	return &Order{
		ID: uuid.New(), UserID: uuid.New(), TotalCents: 350, Currency: "EUR",
		orderState: orderState{Status: OrderStatusPending, PaymentStatus: "pending", command: authorize,
			paymentMethod: "pm_card_visa", LatestPaymentID: uuid.New()},
	}
}

func TestPaymentClient(t *testing.T) {
	order := pendingOrder()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/v1/payments/authorize" ||
			r.Header.Get("X-Service-Token") != "internal" ||
			r.Header.Get("Idempotency-Key") != "payments.authorize:"+order.ID.String() {
			t.Error("incorrect service request")
		}
		var req struct {
			paymentResult
			Method string `json:"payment_method"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || !req.matches(order) || req.Method != order.paymentMethod {
			t.Errorf("incorrect checkout payload: %v", err)
		}
		req.Status = "requires_action"
		req.ClientSecret = "secret"
		w.WriteHeader(http.StatusAccepted)
		if err := json.NewEncoder(w).Encode(req.paymentResult); err != nil {
			t.Error(err)
		}
	}))
	defer server.Close()
	client := NewHTTPPaymentClient(server.URL, "internal", zap.NewNop())
	result, err := client.Execute(t.Context(), order)
	if err != nil || !result.accepted || result.Status != "requires_action" {
		t.Fatalf("authorize: %v", err)
	}
	if err := order.applyResponse(order, result); err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(order.ToResponse())
	if err != nil || strings.Contains(string(body), "pm_card_visa") || order.ToResponse().ClientSecret != "secret" || order.paymentMethod != "" {
		t.Fatal("challenge or token handling failed")
	}
	order.applyPaymentStatus("authorized")
	if order.command != capture || order.ToResponse().ClientSecret != "" || order.clientSecret != "" {
		t.Fatal("challenge should be cleared")
	}
}

func TestPaymentResponseErrors(t *testing.T) {
	for _, tc := range []struct {
		code     int
		op       string
		isError  bool
		declined bool
		status   string
	}{
		{500, authorize, true, false, ""},
		{409, authorize, true, false, ""},
		{409, void, false, false, "captured"},
		{402, capture, false, true, ""},
		{402, refund, false, true, ""},
		{200, capture, true, false, ""}, // incomplete result
	} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(tc.code)
			_, _ = io.WriteString(w, `{"status":"captured","client_secret":"never-log-me"}`)
		}))
		client := NewHTTPPaymentClient(server.URL, "token", zap.NewNop())
		o := pendingOrder()
		o.command = tc.op
		result, err := client.Execute(t.Context(), o)
		server.Close()
		if (err != nil) != tc.isError || result.declined != tc.declined || result.Status != tc.status ||
			(err != nil && strings.Contains(err.Error(), "never-log-me")) {
			t.Errorf("unexpected outcome for %s %d: %v", tc.op, tc.code, err)
		}
	}
}

func TestCancellationDuringAuthorization(t *testing.T) {
	order := pendingOrder()
	sent := *order
	if err := order.requestCancellation(); err != nil {
		t.Fatal(err)
	}
	if order.command != authorize || !order.CancellationPending {
		t.Fatal("authorization not reconciled")
	}
	if err := order.applyResponse(&sent, paymentResult{Status: "authorized"}); err != nil {
		t.Fatal(err)
	}
	if order.command != void {
		t.Fatal("cancellation must prevent capture")
	}
	order.applyPaymentStatus("authorized")
	if err := order.applyResponse(order, paymentResult{accepted: true, Status: "processing"}); err != nil {
		t.Fatal(err)
	}
	if order.Status == OrderStatusCancelled || order.command != "" {
		t.Fatal("void is still pending")
	}
	order.applyPaymentStatus("voided")
	order.applyPaymentStatus("captured")
	if order.Status != OrderStatusCancelled || order.command != "" {
		t.Fatal("late event reopened a cancelled order")
	}
}

func TestCancellationRacingCapture(t *testing.T) {
	order := pendingOrder()
	order.applyPaymentStatus("authorized")
	sent := *order
	if err := order.requestCancellation(); err != nil {
		t.Fatal(err)
	}
	if err := order.applyResponse(&sent, paymentResult{Status: "captured"}); err != nil {
		t.Fatal(err)
	}
	if order.command != void {
		t.Fatal("superseded HTTP reply changed order state")
	}
	// A void conflict carrying status=captured must compensate with a refund.
	if err := order.applyResponse(order, paymentResult{Status: "captured"}); err != nil {
		t.Fatal(err)
	}
	if order.Status != OrderStatusPending || order.command != refund {
		t.Fatal("missing refund after capture")
	}
	key := order.paymentKey(refund)
	if err := order.applyResponse(order, paymentResult{declined: true}); err != nil {
		t.Fatal(err)
	}
	if order.Status == OrderStatusCancelled || order.CancellationPending {
		t.Fatal("declined refund cancelled order")
	}
	if err := order.requestCancellation(); err != nil {
		t.Fatal(err)
	}
	if order.command != refund || order.paymentKey(refund) == key {
		t.Fatal("new attempt must use a distinct key")
	}
	if err := order.applyResponse(order, paymentResult{Status: "refunded"}); err != nil {
		t.Fatal(err)
	}
	if order.Status != OrderStatusCancelled {
		t.Fatal("successful refund did not cancel order")
	}
}

func TestNoDuplicateOrLatePaymentEffect(t *testing.T) {
	order := pendingOrder()
	order.applyPaymentStatus("authorized")
	if err := order.applyResponse(order, paymentResult{accepted: true, Status: "processing"}); err != nil {
		t.Fatal(err)
	}
	order.applyPaymentStatus("authorized")
	if order.Status != OrderStatusPending || order.command != "" {
		t.Fatal("duplicate capture scheduled")
	}
	order.applyPaymentStatus("captured")
	order.applyPaymentStatus("failed")
	order.applyPaymentStatus("authorized")
	if order.Status != OrderStatusConfirmed || order.command != "" {
		t.Fatal("late events changed a confirmed order")
	}
}

func TestOrderAuthentication(t *testing.T) {
	h := NewHandler(nil, zap.NewNop(), nil)
	userID := uuid.New()
	for _, tc := range []struct {
		configured, header, id string
		want                   int
	}{
		{"", "", userID.String(), 401},
		{"token", "", userID.String(), 401},
		{"token", "other", userID.String(), 401},
		{"token", "token", "", 401},
		{"token", "token", uuid.Nil.String(), 401},
		{"token", "token", userID.String(), 200},
	} {
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodGet, "/", nil)
		request.Header.Set("X-Service-Token", tc.header)
		request.Header.Set("X-User-ID", tc.id)
		h.authenticate(tc.configured)(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			if owner(r) != userID {
				t.Error("missing owner")
			}
		})).ServeHTTP(recorder, request)
		if recorder.Code != tc.want || !strings.Contains(recorder.Header().Get("Cache-Control"), "no-store") {
			t.Errorf("got %d want %d", recorder.Code, tc.want)
		}
	}
}

func TestCheckoutFingerprint(t *testing.T) {
	req := CreateOrderRequest{
		IdempotencyKey: "key", Currency: "USD", PaymentMethod: "pm_card_visa",
		Items: []OrderItemRequest{{ProductID: uuid.New(), Qty: 2}, {ProductID: uuid.New(), Qty: 1}},
	}
	first, err := checkoutFingerprint(req)
	if err != nil || first.keyHash == "" || first.requestHash == "" {
		t.Fatalf("missing fingerprint: %v", err)
	}
	req.Items[0], req.Items[1] = req.Items[1], req.Items[0]
	same, err := checkoutFingerprint(req)
	if err != nil || first != same {
		t.Fatalf("line order changed fingerprint: %v", err)
	}
	req.PaymentMethod = "pm_other"
	other, err := checkoutFingerprint(req)
	if err != nil || first.keyHash != other.keyHash || first.requestHash == other.requestHash {
		t.Fatalf("instrument change ignored: %v", err)
	}
}
