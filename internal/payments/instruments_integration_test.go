//go:build integration

package payments

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"go.uber.org/zap/zaptest"

	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
	"shop-platform/internal/testutil"
)

// The server intentionally loses the first response to every important POST.
// The original Stripe keys must survive all retries and no credentials may
// appear on the public read/event side.
func TestSavedInstruments(t *testing.T) {
	ctx, log := t.Context(), zaptest.NewLogger(t)
	db := testutil.Postgres(t, "payments")
	repo := NewRepository(db, log)
	pair := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	other := scope.Pair{ApplicationID: pair.ApplicationID, ShopID: uuid.New()}
	owner, foreign := uuid.New(), uuid.New()
	var wrongCustomer, wrongSetup, expired, failDetach, failCharge atomic.Bool
	var charges, detaches atomic.Int32
	var customerKey, setupKey, chargeKey, detachKey atomic.Pointer[string]
	sameKey := func(r *http.Request, stored *atomic.Pointer[string]) bool {
		key := r.Header.Get("Idempotency-Key")
		if _, err := uuid.Parse(key); err != nil {
			t.Error("missing provider idempotency key")
		}
		if stored.CompareAndSwap(nil, &key) {
			return false
		}
		if key != *stored.Load() {
			t.Error("provider idempotency key changed")
		}
		return true
	}
	failDetach.Store(true)
	failCharge.Store(true)
	psp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/capture") && r.URL.Path != "/v1/refunds" && r.Header.Get("Stripe-Version") != "2026-12-16.endive" {
			t.Error("missing version on saved instrument request")
		}
		switch r.Method + " " + r.URL.Path {
		case "POST /v1/customers":
			if !sameKey(r, &customerKey) {
				w.WriteHeader(503)
				return
			}
			_, _ = fmt.Fprint(w, `{"id":"cus_buyer","livemode":false}`)
		case "POST /v1/setup_intents":
			setup := r.FormValue("metadata[internal_setup_id]")
			if setup == "" || r.FormValue("usage") != "on_session" || r.FormValue("customer") != "cus_buyer" || r.FormValue("allowed_payment_method_types[]") != "card" {
				t.Error("missing on-session customer binding")
			}
			if !sameKey(r, &setupKey) {
				w.WriteHeader(503)
				return
			}
			_, _ = fmt.Fprintf(w, `{"id":"seti_test","status":"requires_payment_method","customer":"cus_buyer","usage":"on_session","metadata":{"internal_setup_id":%q},"livemode":false,"client_secret":"seti_test_secret_sdk"}`, setup)
		case "GET /v1/setup_intents/seti_test":
			setup := *setupKey.Load()
			if wrongSetup.Load() {
				setup = uuid.NewString()
			}
			_, _ = fmt.Fprintf(w, `{"id":"seti_test","status":"succeeded","customer":"cus_buyer","usage":"on_session","metadata":{"internal_setup_id":%q},"livemode":false,"payment_method":"pm_saved"}`, setup)
		case "GET /v1/payment_methods/pm_saved":
			customer := "cus_buyer"
			if wrongCustomer.Load() {
				customer = "cus_another"
			}
			year := time.Now().UTC().Year() + 3
			if expired.Load() {
				year -= 4
			}
			_, _ = fmt.Fprintf(w, `{"id":"pm_saved","customer":%q,"type":"card","livemode":false,"card":{"brand":"visa","last4":"4242","exp_month":12,"exp_year":%d}}`, customer, year)
		case "POST /v1/payment_methods/pm_saved/detach":
			detaches.Add(1)
			sameKey(r, &detachKey)
			if failDetach.Load() {
				w.WriteHeader(503)
				return
			}
			_, _ = fmt.Fprint(w, `{"id":"pm_saved","customer":null,"livemode":false}`)
		case "POST /v1/payment_intents":
			charges.Add(1)
			sameKey(r, &chargeKey)
			if r.FormValue("customer") != "cus_buyer" || r.FormValue("payment_method") != "pm_saved" || r.FormValue("allowed_payment_method_types[]") != "card" || r.FormValue("off_session") == "true" {
				t.Error("incorrect saved payment form")
			}
			if failCharge.Swap(false) {
				w.WriteHeader(503)
				return
			}
			_, _ = fmt.Fprint(w, `{"id":"pi_order","status":"requires_capture","customer":"cus_buyer","payment_method":"pm_saved","amount":400,"amount_capturable":400,"currency":"eur"}`)
		case "POST /v1/payment_intents/pi_order/capture":
			_, _ = fmt.Fprint(w, `{"id":"pi_order","status":"succeeded","amount":400,"amount_received":400,"currency":"eur"}`)
		case "POST /v1/refunds":
			if r.FormValue("payment_intent") != "pi_order" {
				t.Error("wrong refund target")
			}
			_, _ = fmt.Fprint(w, `{"id":"re_order","payment_intent":"pi_order","status":"succeeded","amount":400,"currency":"eur"}`)
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer psp.Close()
	info := connectionInfo{ID: uuid.New(), Pair: pair, Account: "acct_test", Provider: ProviderStripe, Mode: "test", Enabled: true, Capabilities: []capability{{Method: "card", Mode: "manual", Minimum: 1, Maximum: 10000, Currencies: []string{"EUR", "USD"}}}}
	manifest := &manifest{Actor: uuid.New(), Revision: 1, Connections: []connectionConfig{{connectionInfo: info}}}
	reg := &ProviderRegistry{revision: 1, connections: map[uuid.UUID]*connection{info.ID: {connectionInfo: info, provider: NewStripeProvider("test", psp.URL)}}}
	if err := repo.applyConnections(ctx, manifest, []byte("revision"), reg); err != nil {
		t.Fatal(err)
	}
	svc := NewService(repo, log, testMetrics(), time.Hour, reg)
	token, limited := uuid.NewString(), uuid.NewString()
	policyPath := filepath.Join(t.TempDir(), "grants.json")
	grants := fmt.Sprintf(`[{"application_id":%q,"shop_id":%q,"tokens":[%q],"permissions":["payments.methods","payments.create","payments.instruments.setup","payments.instruments.read","payments.instruments.detach","payments.instruments.use"]},{"application_id":%q,"shop_id":%q,"tokens":[%q],"permissions":["payments.methods","payments.create"]}]`, pair.ApplicationID, pair.ShopID, token, pair.ApplicationID, pair.ShopID, limited)
	if err := os.WriteFile(policyPath, []byte(grants), 0600); err != nil {
		t.Fatal(err)
	}
	policy, err := scope.Load(policyPath)
	if err != nil {
		t.Fatal(err)
	}
	router := chi.NewRouter()
	NewHandler(svc, log, "", "").RegisterScopedRoutes(router, policy)
	post := func(auth, path, key string, body any, code int) []byte {
		t.Helper()
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest("POST", pair.Path()+"/payments"+path, strings.NewReader(string(raw)))
		req.Header.Set("Authorization", "Bearer "+auth)
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		if w.Code != code || !strings.Contains(w.Header().Get("Cache-Control"), "no-store") {
			t.Fatalf("POST %s got %d want %d", path, w.Code, code)
		}
		for _, secret := range []string{"pm_saved", "cus_buyer", owner.String(), "acct_test", "internal_setup_id"} {
			if strings.Contains(w.Body.String(), secret) {
				t.Fatal("leaked instrument data")
			}
		}
		return w.Body.Bytes()
	}
	setup := paymentv2.SetupInstrumentRequest{OwnerID: owner, Currency: "EUR"}
	post(token, "/instruments/setup", "setup", setup, 400)
	setup.Consent = true
	post(limited, "/instruments/setup", "setup", setup, 403)
	post(token, "/instruments/setup", "", setup, 400)
	post(token, "/instruments/setup", "setup", setup, 503)
	post(token, "/instruments/setup", "setup", setup, 503)
	var res paymentv2.SetupInstrumentResponse
	if json.Unmarshal(post(token, "/instruments/setup", "setup", setup, 200), &res) != nil || res.ClientSecret != "seti_test_secret_sdk" || res.SetupID.String() != *setupKey.Load() {
		t.Fatal("setup not recovered")
	}
	setup.Currency = "USD"
	post(token, "/instruments/setup", "setup", setup, 409)
	setup.Currency = "EUR"
	confirm := paymentv2.ConfirmInstrumentRequest{OwnerID: owner, SetupID: res.SetupID}
	if _, err := svc.confirmInstrument(ctx, other, confirm); !errors.Is(err, ErrPaymentNotFound) {
		t.Fatal("cross-store confirm")
	}
	post(token, "/instruments/confirm", "", paymentv2.ConfirmInstrumentRequest{OwnerID: foreign, SetupID: res.SetupID}, 404)
	for _, flag := range []*atomic.Bool{&wrongSetup, &wrongCustomer, &expired} {
		flag.Store(true)
		post(token, "/instruments/confirm", "", confirm, 409)
		flag.Store(false)
	}
	var display paymentv2.SavedInstrument
	response := post(token, "/instruments/confirm", "", confirm, 200)
	if json.Unmarshal(response, &display) != nil || display.Brand != "visa" || display.Last4 != "4242" || display.SavedInstrumentID == uuid.Nil {
		t.Fatal("display mismatch")
	}
	if string(response) != string(post(token, "/instruments/confirm", "", confirm, 200)) {
		t.Fatal("duplicate setup")
	}
	post(token, "/instruments/setup", "setup", setup, 409)
	list := func(user uuid.UUID, n int) {
		t.Helper()
		var items paymentv2.SavedInstruments
		if json.Unmarshal(post(token, "/instruments/list", "", paymentv2.ListInstrumentsRequest{OwnerID: user}, 200), &items) != nil || items.Instruments == nil || len(items.Instruments) != n {
			t.Fatal("incorrect saved list")
		}
	}
	list(owner, 1)
	list(foreign, 0)
	q := paymentv2.MethodQuery{AmountMinor: 400, Currency: "EUR", MethodID: "card", OwnerID: owner, SavedInstrumentID: display.SavedInstrumentID}
	post(limited, "/methods", "", q, 403)
	post(token, "/methods", "", q, 200)
	q.OwnerID = foreign
	post(token, "/methods", "", q, 400)
	q.OwnerID = owner
	q.InstrumentToken = "pm_saved"
	post(token, "/methods", "", q, 400)
	raw := paymentv2.MethodQuery{AmountMinor: 400, Currency: "EUR", MethodID: "card", InstrumentToken: "pm_saved"}
	post(token, "/methods", "", raw, 400)
	create := paymentv2.Create{PaymentID: uuid.New(), ExternalOrderID: "order", MethodID: "card", CaptureMode: "manual", Currency: "EUR", AmountMinor: 400, OwnerID: owner, SavedInstrumentID: display.SavedInstrumentID}
	post(limited, "", "pay", create, 403)
	create.OwnerID = foreign
	post(token, "", "pay", create, 400)
	create.OwnerID = owner
	wrongCustomer.Store(true)
	post(token, "", "badowner", create, 402)
	wrongCustomer.Store(false)
	if charges.Load() != 0 {
		t.Fatal("charged wrong customer")
	}
	create.PaymentID = uuid.New()
	post(token, "", "pay", create, 503)
	detach := paymentv2.DetachInstrumentRequest{OwnerID: foreign, SavedInstrumentID: display.SavedInstrumentID}
	post(token, "/instruments/detach", "", detach, 404)
	detach.OwnerID = owner
	post(token, "/instruments/detach", "", detach, 202)
	if detaches.Load() != 0 {
		t.Fatal("lost authorization was still pending")
	}
	list(owner, 0)
	q.InstrumentToken = ""
	post(token, "/methods", "", q, 400)
	another := create
	another.PaymentID = uuid.New()
	post(token, "", "another", another, 400)
	post(token, "/instruments/confirm", "", confirm, 409)
	if _, err := db.Exec(ctx, `UPDATE payments.idempotency_keys SET retry_at=now() WHERE response_status=0`); err != nil {
		t.Fatal(err)
	}
	if err := svc.resumeOperations(ctx); err != nil {
		t.Fatal(err)
	}
	post(token, "", "pay", create, 200)
	post(token, "/instruments/detach", "", detach, 202)
	failDetach.Store(false)
	if _, err := db.Exec(ctx, `UPDATE payments.saved_instruments SET retry_at=now()`); err != nil {
		t.Fatal(err)
	}
	if err := svc.revokeInstruments(ctx); err != nil {
		t.Fatal(err)
	}
	post(token, "/instruments/detach", "", detach, 204)
	post(token, "/methods", "", raw, 400)
	if charges.Load() != 2 || detaches.Load() != 2 {
		t.Fatalf("unexpected calls %d %d", charges.Load(), detaches.Load())
	}
	for _, kind := range []string{capture, refund} {
		op := &operation{Pair: pair, PaymentID: create.PaymentID, Kind: kind, Key: kind}
		if err := svc.executeV2(ctx, op); err != nil || op.Code != 200 {
			t.Fatalf("%s after detach: %v", kind, err)
		}
	}
	var unsafe bool
	if err := db.QueryRow(ctx, `SELECT EXISTS(SELECT FROM payments.saved_instruments WHERE method_ref IS NOT NULL OR brand IS NOT NULL OR last4 IS NOT NULL OR intent_ref IS NOT NULL)
 OR EXISTS(SELECT FROM payments.outbox WHERE payload::text ~ 'pm_saved|customer|owner_id|saved_instrument|seti_|last4|cus_buyer')
 OR EXISTS(SELECT FROM payments.payments WHERE payment_method IS NOT NULL)`).Scan(&unsafe); err != nil || unsafe {
		t.Fatal("instrument details were retained or leaked")
	}
}

func TestInstrumentsExpiryAndRevocation(t *testing.T) {
	ctx, log := t.Context(), zaptest.NewLogger(t)
	db := testutil.Postgres(t, "payments")
	repo := NewRepository(db, log)
	pair := scope.Pair{ApplicationID: uuid.New(), ShopID: uuid.New()}
	owner := uuid.New()
	var ids sync.Map
	var current atomic.Value
	var detached atomic.Bool
	var detaches, cancels atomic.Int32
	started, release := make(chan struct{}), make(chan struct{})
	var wait atomic.Bool
	psp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/customers" {
			_, _ = fmt.Fprint(w, `{"id":"cus_owner","livemode":false}`)
			return
		}
		parts := strings.Split(r.URL.Path, "/")
		switch parts[2] {
		case "setup_intents":
			var name string
			status := "succeeded"
			if len(parts) == 3 {
				name = current.Load().(string)
				ids.Store(name, r.FormValue("metadata[internal_setup_id]"))
				status = "requires_payment_method"
			} else {
				name = strings.TrimPrefix(parts[3], "seti_")
				if name == "abandoned" {
					status = "requires_action"
					if r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/cancel") {
						cancels.Add(1)
						status = "canceled"
					}
				}
			}
			setup, _ := ids.Load(name)
			_, _ = fmt.Fprintf(w, `{"id":"seti_%[1]s","customer":"cus_owner","livemode":false,"status":"%[2]s","client_secret":"seti_%[1]s_secret_test","payment_method":"pm_%[1]s","usage":"on_session","metadata":{"internal_setup_id":"%[3]s"}}`, name, status, setup)
		case "payment_methods":
			id := parts[3]
			if r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/detach") {
				detaches.Add(1)
				_, _ = fmt.Fprintf(w, `{"id":%q,"livemode":false,"customer":null}`, id)
				return
			}
			if id == "pm_external" && detached.Load() {
				_, _ = fmt.Fprintf(w, `{"id":%q,"livemode":false,"customer":null}`, id)
				return
			}
			if id == "pm_race" && wait.Swap(false) {
				close(started)
				select {
				case <-release:
				case <-r.Context().Done():
					return
				}
			}
			_, _ = fmt.Fprintf(w, `{"id":%q,"customer":"cus_owner","type":"card","livemode":false,"card":{"brand":"visa","last4":"4242","exp_month":12,"exp_year":2040}}`, id)
		default:
			t.Error("revocation raced a charge")
			w.WriteHeader(500)
		}
	}))
	defer psp.Close()
	info := connectionInfo{ID: uuid.New(), Pair: pair, Account: "acct_test", Provider: ProviderStripe, Mode: "test", Enabled: true, Capabilities: []capability{{Method: "card", Mode: "manual", Minimum: 1, Maximum: 10000, Currencies: []string{"EUR"}}}}
	manifest := &manifest{Actor: uuid.New(), Revision: 1, Connections: []connectionConfig{{connectionInfo: info}}}
	reg := &ProviderRegistry{revision: 1, connections: map[uuid.UUID]*connection{info.ID: {connectionInfo: info, provider: NewStripeProvider("test", psp.URL), webhookSecrets: []string{"key"}}}}
	if err := repo.applyConnections(ctx, manifest, []byte("revision"), reg); err != nil {
		t.Fatal(err)
	}
	svc := NewService(repo, log, testMetrics(), time.Hour, reg)
	makeCard := func(name string, confirm bool) uuid.UUID {
		t.Helper()
		current.Store(name)
		res, err := svc.setupInstrument(ctx, pair, paymentv2.SetupInstrumentRequest{OwnerID: owner, Currency: "EUR", Consent: true}, name)
		if err != nil {
			t.Fatal(err)
		}
		in := paymentv2.ConfirmInstrumentRequest{OwnerID: owner, SetupID: res.SetupID}
		if !confirm {
			if _, err := db.Exec(ctx, `UPDATE payments.saved_instruments SET expires_at=now() WHERE setup_id=$1`, res.SetupID); err != nil {
				t.Fatal(err)
			}
			if _, err := svc.confirmInstrument(ctx, pair, in); !errors.Is(err, errInstrumentState) {
				t.Fatal("accepted expired setup")
			}
			return uuid.Nil
		}
		display, err := svc.confirmInstrument(ctx, pair, in)
		if err != nil {
			t.Fatal(err)
		}
		return display.SavedInstrumentID
	}
	makeCard("abandoned", false)
	makeCard("forgotten", false)
	expired := makeCard("expired", true)
	if _, err := db.Exec(ctx, `UPDATE payments.saved_instruments SET exp_year=2001 WHERE id=$1`, expired); err != nil {
		t.Fatal(err)
	}
	if list, err := svc.listInstruments(ctx, pair, owner); err != nil || len(list.Instruments) != 0 {
		t.Fatal("listed expired method")
	}
	if err := svc.revokeInstruments(ctx); err != nil || cancels.Load() != 1 || detaches.Load() != 2 {
		t.Fatalf("incomplete setup cleanup: %v", err)
	}
	makeCard("external", true)
	handler := chi.NewRouter()
	NewHandler(svc, log, "", "").RegisterScopedRoutes(handler, nil)
	event := `{"type":"payment_method.detached","livemode":false,"data":{"object":{"id":"pm_external"}}}`
	postConnectionEvent(t, handler, connectionHook+info.ID.String(), "key", event, 204)
	if list, err := svc.listInstruments(ctx, pair, owner); err != nil || len(list.Instruments) != 1 {
		t.Fatal("unverified webhook revoked a method")
	}
	detached.Store(true)
	postConnectionEvent(t, handler, connectionHook+info.ID.String(), "key", event, 204)
	if list, err := svc.listInstruments(ctx, pair, owner); err != nil || len(list.Instruments) != 0 {
		t.Fatal("external revocation lost")
	}
	if err := svc.revokeInstruments(ctx); err != nil || detaches.Load() != 2 {
		t.Fatal("unnecessary detach")
	}
	raceID := makeCard("race", true)
	create := &paymentv2.Create{PaymentID: uuid.New(), ExternalOrderID: "order", MethodID: "card", CaptureMode: "manual", Currency: "EUR", AmountMinor: 400, OwnerID: owner, SavedInstrumentID: raceID}
	op := &operation{Pair: pair, PaymentID: create.PaymentID, Kind: authorize, Key: "race", Create: create}
	wait.Store(true)
	finished := make(chan error, 1)
	go func() { finished <- svc.executeV2(ctx, op) }()
	select {
	case <-started:
	case err := <-finished:
		t.Fatalf("no instrument lookup: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("no lookup")
	}
	done, err := svc.detachInstrument(ctx, pair, paymentv2.DetachInstrumentRequest{OwnerID: owner, SavedInstrumentID: raceID})
	close(release)
	if !done || err != nil {
		t.Fatalf("revocation failed: %v", err)
	}
	if err := <-finished; err != nil || op.Code != 402 {
		t.Fatalf("revocation failed to fence charge: %d %v", op.Code, err)
	}
	var pending int
	if err := db.QueryRow(ctx, `SELECT count(*) FROM payments.saved_instruments WHERE detached_at IS NULL OR method_ref IS NOT NULL OR intent_ref IS NOT NULL`).Scan(&pending); err != nil || pending != 0 {
		t.Fatalf("pending cleanup %d %v", pending, err)
	}
}
