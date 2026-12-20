// Package cors provides built-in Connect-RPC-aware CORS middleware for the
// public API server.
package cors

import (
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/soasurs/cordis/services/api/v1/config"
)

var (
	defaultAllowedMethods = []string{
		http.MethodPost,
		http.MethodGet,
		http.MethodOptions,
	}
	defaultAllowedHeaders = []string{
		"Content-Type",
		"Authorization",
		"Connect-Protocol-Version",
		"Connect-Timeout-Ms",
		"Grpc-Timeout",
		"X-Grpc-Web",
		"X-User-Agent",
	}
	defaultExposedHeaders = []string{
		"Connect-Content-Encoding",
		"Grpc-Status",
		"Grpc-Message",
		"Grpc-Status-Details-Bin",
		"Retry-After",
	}
)

// Middleware wraps next with CORS header and preflight handling when cfg.Enabled
// is true. When disabled it returns next unchanged.
func Middleware(cfg config.CORSConfig, next http.Handler) http.Handler {
	if !cfg.Enabled {
		return next
	}
	methods := cfg.AllowedMethods
	if len(methods) == 0 {
		methods = defaultAllowedMethods
	}
	headers := cfg.AllowedHeaders
	if len(headers) == 0 {
		headers = defaultAllowedHeaders
	}
	exposed := cfg.ExposedHeaders
	if len(exposed) == 0 {
		exposed = defaultExposedHeaders
	}
	allowMethods := strings.Join(methods, ", ")
	allowHeaders := strings.Join(headers, ", ")
	exposeHeaders := strings.Join(exposed, ", ")
	maxAge := ""
	if cfg.MaxAge > 0 {
		maxAge = strconv.FormatInt(int64(cfg.MaxAge.Seconds()), 10)
	}
	allowWildcard := !cfg.AllowCredentials && slices.Contains(cfg.AllowedOrigins, "*")

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Vary", "Origin")
		origin := r.Header.Get("Origin")
		if origin == "" {
			next.ServeHTTP(w, r)
			return
		}

		allowed := allowWildcard || slices.Contains(cfg.AllowedOrigins, origin)
		if r.Method == http.MethodOptions && r.Header.Get("Access-Control-Request-Method") != "" {
			w.Header().Add("Vary", "Access-Control-Request-Method")
			w.Header().Add("Vary", "Access-Control-Request-Headers")
			if !allowed {
				http.Error(w, "cors origin not allowed", http.StatusForbidden)
				return
			}
			setOriginHeader(w.Header(), origin, allowWildcard, cfg.AllowCredentials)
			w.Header().Set("Access-Control-Allow-Methods", allowMethods)
			w.Header().Set("Access-Control-Allow-Headers", allowHeaders)
			if maxAge != "" {
				w.Header().Set("Access-Control-Max-Age", maxAge)
			}
			w.WriteHeader(http.StatusNoContent)
			return
		}

		if allowed {
			setOriginHeader(w.Header(), origin, allowWildcard, cfg.AllowCredentials)
			w.Header().Set("Access-Control-Expose-Headers", exposeHeaders)
		}
		next.ServeHTTP(w, r)
	})
}

func setOriginHeader(h http.Header, origin string, allowWildcard, allowCredentials bool) {
	if allowWildcard {
		h.Set("Access-Control-Allow-Origin", "*")
		return
	}
	h.Set("Access-Control-Allow-Origin", origin)
	if allowCredentials {
		h.Set("Access-Control-Allow-Credentials", "true")
	}
}
