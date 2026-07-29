package idempotency

import (
	"net/http"
	"time"
)

// Option defines a functional option for configuring the Idempotency Middleware.
type Option func(*Config)

// StatusFilterFunc determines whether a given HTTP status code should be cached.
type StatusFilterFunc func(statusCode int) bool

// TenantExtractorFunc extracts a unique tenant or user identifier from an incoming HTTP request.
type TenantExtractorFunc func(r *http.Request) string

// Config holds all middleware settings.
type Config struct {
	HeaderName      string
	Store           *Store
	EnforceMethods  map[string]bool
	ShouldCache     StatusFilterFunc
	InFlightTimeout time.Duration
	TenantExtractor TenantExtractorFunc
}

// defaultConfig produces standard default configurations.
func defaultConfig() Config {
	return Config{
		HeaderName: "Idempotency-Key",
		EnforceMethods: map[string]bool{
			http.MethodPost: true,
		},
		ShouldCache: func(statusCode int) bool {
			// Cache client errors (4xx) and successes (2xx, 3xx); do NOT cache server errors (5xx).
			return statusCode < 500
		},
		InFlightTimeout: 10 * time.Second,
		TenantExtractor: func(r *http.Request) string {
			// Default tenant extractor checks common user/tenant headers or Auth headers
			if uid := r.Header.Get("X-User-ID"); uid != "" {
				return uid
			}
			if tid := r.Header.Get("X-Tenant-ID"); tid != "" {
				return tid
			}
			if auth := r.Header.Get("Authorization"); auth != "" {
				return auth
			}
			return ""
		},
	}
}

// WithHeaderName configures a custom HTTP header for idempotency keys.
func WithHeaderName(header string) Option {
	return func(c *Config) {
		if header != "" {
			c.HeaderName = header
		}
	}
}

// WithStore sets a custom Store instance.
func WithStore(store *Store) Option {
	return func(c *Config) {
		if store != nil {
			c.Store = store
		}
	}
}

// WithMethods specifies which HTTP methods enforce idempotency check.
func WithMethods(methods ...string) Option {
	return func(c *Config) {
		m := make(map[string]bool)
		for _, method := range methods {
			m[method] = true
		}
		c.EnforceMethods = m
	}
}

// WithStatusFilter provides a custom rule for which HTTP responses are cached.
func WithStatusFilter(filter StatusFilterFunc) Option {
	return func(c *Config) {
		if filter != nil {
			c.ShouldCache = filter
		}
	}
}

// WithInFlightTimeout sets the maximum duration a concurrent retry will wait for an in-flight request.
func WithInFlightTimeout(d time.Duration) Option {
	return func(c *Config) {
		if d > 0 {
			c.InFlightTimeout = d
		}
	}
}

// WithTenantExtractor configures a custom function to extract User/Tenant ID for multi-user key scoping.
func WithTenantExtractor(extractor TenantExtractorFunc) Option {
	return func(c *Config) {
		if extractor != nil {
			c.TenantExtractor = extractor
		}
	}
}
