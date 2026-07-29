package idempotency

import (
	"context"
	"fmt"
	"net/http"
	"time"
)

// Middleware wraps http.Handlers to provide idempotency-key semantics with multi-user isolation.
type Middleware struct {
	config Config
}

// New constructs a new Idempotency Middleware with optional configurations.
func New(opts ...Option) *Middleware {
	cfg := defaultConfig()
	for _, opt := range opts {
		opt(&cfg)
	}

	if cfg.Store == nil {
		cfg.Store = NewStore(24*time.Hour, 10000, 1*time.Minute)
	}

	return &Middleware{config: cfg}
}

// Store returns the underlying storage engine used by the middleware.
func (m *Middleware) Store() *Store {
	return m.config.Store
}

// Handler wraps the given http.Handler with idempotency enforcement.
func (m *Middleware) Handler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// 1. Skip non-enforced HTTP methods (e.g. GET, PUT if only POST is enforced)
		if !m.config.EnforceMethods[r.Method] {
			next.ServeHTTP(w, r)
			return
		}

		// 2. Pass through requests lacking an idempotency key header
		rawKey := r.Header.Get(m.config.HeaderName)
		if rawKey == "" {
			next.ServeHTTP(w, r)
			return
		}

		// 3. Multi-User Tenant / User isolation: construct scoped store key
		tenantID := ""
		if m.config.TenantExtractor != nil {
			tenantID = m.config.TenantExtractor(r)
		}
		scopedKey := rawKey
		if tenantID != "" {
			scopedKey = tenantID + ":" + rawKey
		}

		// 4. Compute request fingerprint (Method + Path + Query + Body hash)
		fp, err := ComputeFingerprint(r)
		if err != nil {
			http.Error(w, "Failed to compute request fingerprint: "+err.Error(), http.StatusBadRequest)
			return
		}

		// Loop to allow a waiting retry to take over primary execution if first attempt aborts
		for {
			res := m.config.Store.AcquireOrLookup(scopedKey, fp)

			switch res.State {
			case StateFingerprintMismatch:
				w.Header().Set("Content-Type", "text/plain; charset=utf-8")
				w.WriteHeader(http.StatusBadRequest)
				fmt.Fprintln(w, "Idempotency-Key payload mismatch: request method, path, query, or body does not match the original request")
				return

			case StateCompleted:
				m.replayResponse(w, res.Response)
				return

			case StateInFlight:
				// Wait for the primary execution to finish, context cancellation, or timeout
				ctx, cancel := context.WithTimeout(r.Context(), m.config.InFlightTimeout)
				select {
				case <-res.Done:
					cancel()
					// Primary finished; loop back to AcquireOrLookup to get completed response or execute if primary aborted
					continue
				case <-ctx.Done():
					cancel()
					w.Header().Set("Retry-After", "1")
					w.Header().Set("Content-Type", "text/plain; charset=utf-8")
					w.WriteHeader(http.StatusConflict)
					fmt.Fprintln(w, "A request with this Idempotency-Key is currently in progress")
					return
				}

			case StateNotFound:
				// We acquired the in-flight lock for primary execution
				m.executePrimary(next, w, r, scopedKey)
				return
			}
		}
	})
}

// executePrimary runs the wrapped handler and commits or aborts the key based on response outcome.
func (m *Middleware) executePrimary(next http.Handler, w http.ResponseWriter, r *http.Request, scopedKey string) {
	rec := newResponseRecorder(w)

	committed := false
	defer func() {
		if r := recover(); r != nil {
			if !committed {
				m.config.Store.Abort(scopedKey)
			}
			panic(r) // Re-throw panic after releasing lock
		}
	}()

	next.ServeHTTP(rec, r)

	// Evaluate caching decision based on status code
	if m.config.ShouldCache(rec.statusCode) {
		m.config.Store.Commit(scopedKey, rec.toCachedResponse())
		committed = true
	} else {
		m.config.Store.Abort(scopedKey)
	}
}

// replayResponse writes a previously cached response to the client ResponseWriter.
func (m *Middleware) replayResponse(w http.ResponseWriter, cached *CachedResponse) {
	// Copy cached headers
	for k, v := range cached.Header {
		for _, val := range v {
			w.Header().Add(k, val)
		}
	}
	// Add header indicating response was served from idempotency cache
	w.Header().Set("Idempotency-Replayed", "true")

	w.WriteHeader(cached.StatusCode)
	w.Write(cached.Body)
}
