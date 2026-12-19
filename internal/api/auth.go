package api

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"time"
)

var requestSeq atomic.Uint64

// requestIDMiddleware echoes an inbound X-Request-ID or generates one so
// every response can be correlated in logs (§12.1).
func requestIDMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := strings.TrimSpace(r.Header.Get("X-Request-ID"))
		if id == "" {
			id = newRequestID()
		}
		w.Header().Set("X-Request-ID", id)
		next.ServeHTTP(w, r)
	})
}

func newRequestID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err == nil {
		return hex.EncodeToString(b[:])
	}
	return fmt.Sprintf("req-%d-%d", time.Now().UTC().UnixNano(), requestSeq.Add(1))
}

// withAuth enforces Authorization: Bearer <token> on everything except
// /v1/healthz and /v1/version (§12.1). Empty token means auth is disabled for
// loopback development/tests.
func (s *Server) withAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.deps.AuthToken == "" || r.URL.Path == "/v1/healthz" || r.URL.Path == "/v1/version" {
			next.ServeHTTP(w, r)
			return
		}
		token := bearerToken(r)
		if token == "" || subtle.ConstantTimeCompare([]byte(token), []byte(s.deps.AuthToken)) != 1 {
			w.Header().Set("WWW-Authenticate", `Bearer realm="agent-fleet"`)
			writeError(w, http.StatusUnauthorized, "unauthorized", "missing or invalid bearer token", false)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func bearerToken(r *http.Request) string {
	parts := strings.Fields(r.Header.Get("Authorization"))
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
		return ""
	}
	return parts[1]
}
