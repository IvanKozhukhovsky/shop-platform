package payments

import (
	"cmp"
	"context"
	"regexp"
	"slices"

	"github.com/jackc/pgx/v5"

	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
)

// Prefixing a raw PAN or security code with pm_ does not make it an instrument.
var cardDigits = regexp.MustCompile(`[0-9]{12,}`)

func validCardToken(token string) bool {
	return stripeMethod.MatchString(token) && paymentv2.ValidInstrumentToken(token[len("pm_"):]) && !cardDigits.MatchString(token)
}

// The manifest may narrow what an adapter implements, never extend it.
func adapterMethods(provider ProviderName) []paymentv2.Method {
	switch provider {
	case ProviderStripe:
		return []paymentv2.Method{{MethodID: "card", CaptureMode: "manual", InstrumentRequired: true}}
	case ProviderQRSimulator:
		return []paymentv2.Method{{MethodID: "qr", CaptureMode: "automatic"}}
	case ProviderMock:
		return []paymentv2.Method{{MethodID: "card", CaptureMode: "manual"}, {MethodID: "qr", CaptureMode: "automatic"}}
	}
	return nil
}

func adapterMethod(provider ProviderName, method, mode string) (paymentv2.Method, bool) {
	for _, m := range adapterMethods(provider) {
		if m.MethodID == method && m.CaptureMode == mode {
			return m, true
		}
	}
	return paymentv2.Method{}, false
}

type offer struct {
	method     paymentv2.Method
	connection *connection
}

// Discovery and creation share the same eligibility rules. The merchant
// account stays internal and only the method is sent to the caller.
func (r *ProviderRegistry) offers(pair scope.Pair, currency string, amount int) []offer {
	var offers []offer
	if r.connections == nil {
		// In-memory registries used by embedded tests. The v2 service requires
		// a manifest at startup and cannot fall back to a global account.
		if provider, ok := r.ByName(r.defaultName); ok && provider.Name() == r.defaultName {
			c := &connection{connectionInfo: connectionInfo{Provider: r.defaultName}, provider: provider}
			for _, m := range adapterMethods(r.defaultName) {
				offers = append(offers, offer{m, c})
			}
		}
		return offers
	}
	for _, c := range r.connections {
		if !c.Enabled || c.Pair != pair || c.provider == nil || c.provider.Name() != c.Provider {
			continue
		}
		for _, cap := range c.Capabilities {
			if m, ok := adapterMethod(c.Provider, cap.Method, cap.Mode); ok && cap.accepts(currency, amount) {
				offers = append(offers, offer{m, c})
			}
		}
	}
	slices.SortFunc(offers, func(a, b offer) int { return cmp.Compare(a.method.MethodID, b.method.MethodID) })
	return offers
}

func (r *ProviderRegistry) checkRevision(ctx context.Context, db interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}) error {
	if r.connections != nil {
		var revision int64
		if err := db.QueryRow(ctx, `SELECT revision FROM payments.connection_revisions ORDER BY revision DESC LIMIT 1`).Scan(&revision); err != nil || revision != r.revision {
			return errConnection
		}
	}
	return nil
}

func validAmount(amount int, currency string) bool {
	return amount > 0 && amount <= 9007199254740991 && currencyCode.MatchString(currency)
}

func (s *Service) methods(ctx context.Context, pair scope.Pair, q paymentv2.MethodQuery) (paymentv2.Methods, error) {
	response := paymentv2.Methods{Pair: pair, AmountMinor: q.AmountMinor, Currency: q.Currency, Methods: []paymentv2.Method{}}
	if !pair.Valid() || !validAmount(q.AmountMinor, q.Currency) || !paymentv2.ValidInstrumentToken(q.InstrumentToken) ||
		!validSelection(q.MethodID, q.OwnerID, q.SavedInstrumentID, q.InstrumentToken) ||
		(q.MethodID == "" && q.InstrumentToken != "") || (q.MethodID != "" && !paymentv2.ValidMethodID(q.MethodID)) {
		return response, errInvalidRequest
	}
	if err := s.registry.checkRevision(ctx, s.repo.db); err != nil {
		return response, err
	}
	for _, o := range s.registry.offers(pair, q.Currency, q.AmountMinor) {
		if q.MethodID != "" {
			if q.MethodID != o.method.MethodID {
				continue
			}
			if err := o.checkInstrument(ctx, s.repo.db, q.OwnerID, q.SavedInstrumentID, q.InstrumentToken); err != nil {
				return response, err
			}
		}
		response.Methods = append(response.Methods, o.method)
	}
	if q.MethodID != "" && len(response.Methods) != 1 {
		return response, errInvalidRequest
	}
	return response, nil
}
