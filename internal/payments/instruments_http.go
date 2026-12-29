package payments

import (
	"net/http"

	"shop-platform/internal/common/paymentv2"
	"shop-platform/internal/common/scope"
)

func (h *Handler) instrumentCommand(action string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		pair := scope.FromContext(ctx)
		var out any
		err := errInvalidRequest
		switch action {
		case "setup":
			var in paymentv2.SetupInstrumentRequest
			if decodeV2(w, r, &in) && len(r.Header.Values("Idempotency-Key")) == 1 {
				out, err = h.service.setupInstrument(ctx, pair, in, r.Header.Get("Idempotency-Key"))
			}
		case "confirm":
			var in paymentv2.ConfirmInstrumentRequest
			if decodeV2(w, r, &in) {
				out, err = h.service.confirmInstrument(ctx, pair, in)
			}
		case "list":
			var in paymentv2.ListInstrumentsRequest
			if decodeV2(w, r, &in) {
				out, err = h.service.listInstruments(ctx, pair, in.OwnerID)
			}
		case "detach":
			var in paymentv2.DetachInstrumentRequest
			if decodeV2(w, r, &in) {
				var done bool
				done, err = h.service.detachInstrument(ctx, pair, in)
				if err == nil {
					if done {
						w.WriteHeader(http.StatusNoContent)
					} else {
						w.WriteHeader(http.StatusAccepted)
					}
					return
				}
			}
		}
		if err != nil {
			h.v2Error(w, err)
			return
		}
		h.respond(w, http.StatusOK, out)
	}
}
