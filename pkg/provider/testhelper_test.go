package provider

import (
	"net/http"
)

// callHandlerFuncWithIssuerInterceptor runs next with the issuer placed in the
// request context, mirroring what the provider's issuer interceptor does in
// production, so handler tests do not have to build a router.
func callHandlerFuncWithIssuerInterceptor(issuer string, w http.ResponseWriter, r *http.Request, next http.HandlerFunc) {
	r = r.WithContext(ContextWithIssuer(r.Context(), issuer))
	next(w, r)
}
