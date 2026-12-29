package scope

import "net/http"

// Guard applies a service grant before selecting the request's database scope.
// Untrusted headers cannot override the pair authenticated against the path.
func Guard(policy *Policy, permission string, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "private, no-store")
		pair, err := Parse(r)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if code := policy.Check(r, pair, permission); code != 0 {
			w.WriteHeader(code)
			return
		}
		next(w, r.WithContext(WithContext(r.Context(), pair)))
	}
}
