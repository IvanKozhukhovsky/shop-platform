// Package scope binds trusted service credentials to application and shop pairs.
package scope

import (
	"context"
	"errors"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
)

const Prefix = "/api/v2/applications/{application_id}/shops/{shop_id}"

type Pair struct {
	ApplicationID uuid.UUID `json:"application_id,omitzero"`
	ShopID        uuid.UUID `json:"shop_id,omitzero"`
}

func (p Pair) Valid() bool {
	return p.ApplicationID != uuid.Nil && p.ShopID != uuid.Nil
}

func (p Pair) Path() string {
	return "/api/v2/applications/" + p.ApplicationID.String() + "/shops/" + p.ShopID.String()
}

func (p Pair) Topic(base string) string {
	return base + ".v2." + p.ApplicationID.String() + "." + p.ShopID.String()
}

// Parse obtains a requested pair, not an authorization decision.
func Parse(r *http.Request) (Pair, error) {
	app, shop := chi.URLParam(r, "application_id"), chi.URLParam(r, "shop_id")
	a, errA := uuid.Parse(app)
	s, errS := uuid.Parse(shop)
	p := Pair{ApplicationID: a, ShopID: s}
	if len(app) != 36 || len(shop) != 36 || errA != nil || errS != nil || !p.Valid() {
		return Pair{}, errors.New("invalid application or shop ID")
	}
	return p, nil
}

type pairKey struct{}

func WithContext(ctx context.Context, p Pair) context.Context {
	return context.WithValue(ctx, pairKey{}, p)
}

// FromContext returns the zero pair in a legacy v1 request.
func FromContext(ctx context.Context) Pair {
	p, ok := ctx.Value(pairKey{}).(Pair)
	if !ok {
		return Pair{}
	}
	return p
}
