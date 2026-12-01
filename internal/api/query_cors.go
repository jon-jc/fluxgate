package api

import (
	"net/http"
	"strings"
)

// browserReadable reports whether a path is one of the read routes a browser
// on another origin may call. Everything else is left without CORS headers.
func browserReadable(path string) bool {
	switch path {
	case "/v1/query", "/v1/metrics", "/v1/labels", PathStream, PathDeadLetters:
		return true
	}
	// One dead letter, by ID: a single segment beneath the collection.
	id, found := strings.CutPrefix(path, PathDeadLetters+"/")
	return found && id != "" && !strings.Contains(id, "/")
}

// queryCORS grants browser reads only to explicitly configured origins. It does
// not grant credentials or bypass tenant authentication, and never enables
// ingestion. Vary applies even to disallowed origins to prevent cache leakage.
func queryCORS(origins []string) func(http.Handler) http.Handler {
	allowed := make(map[string]bool, len(origins))
	for _, origin := range origins {
		allowed[origin] = true
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !browserReadable(r.URL.Path) {
				next.ServeHTTP(w, r)
				return
			}
			w.Header().Add("Vary", "Origin")
			if !allowed[r.Header.Get("Origin")] {
				next.ServeHTTP(w, r)
				return
			}
			if r.Method == http.MethodOptions {
				w.Header().Add("Vary", "Access-Control-Request-Method")
				w.Header().Add("Vary", "Access-Control-Request-Headers")
				if r.Header.Get("Access-Control-Request-Method") != http.MethodGet {
					w.WriteHeader(http.StatusForbidden)
					return
				}
				// Last-Event-ID is not CORS-safelisted, so a browser resuming a
				// stream from another origin preflights it. It means something
				// only on the stream, so it is allowed only there.
				stream := r.URL.Path == PathStream
				for _, header := range strings.Split(r.Header.Get("Access-Control-Request-Headers"), ",") {
					switch strings.ToLower(strings.TrimSpace(header)) {
					case "", "authorization", "accept":
					case "last-event-id":
						if !stream {
							w.WriteHeader(http.StatusForbidden)
							return
						}
					default:
						w.WriteHeader(http.StatusForbidden)
						return
					}
				}
				allowHeaders := "Authorization, Accept"
				if stream {
					allowHeaders += ", Last-Event-ID"
				}
				w.Header().Set("Access-Control-Allow-Origin", r.Header.Get("Origin"))
				w.Header().Set("Access-Control-Allow-Methods", "GET")
				w.Header().Set("Access-Control-Allow-Headers", allowHeaders)
				w.Header().Set("Access-Control-Max-Age", "600")
				w.WriteHeader(http.StatusNoContent)
				return
			}
			if r.Method == http.MethodGet {
				w.Header().Set("Access-Control-Allow-Origin", r.Header.Get("Origin"))
				w.Header().Set("Access-Control-Expose-Headers", "Retry-After, X-Request-Id")
			}
			next.ServeHTTP(w, r)
		})
	}
}
