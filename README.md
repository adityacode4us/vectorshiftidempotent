# VectorShift Idempotency Key Middleware for Go (`net/http`)

A high-performance, zero-dependency Go library (`net/http` standard library only) that provides idempotency enforcement for HTTP POST endpoints with multi-tenant user isolation.

## Features

- 👤 **Multi-User / Multi-Tenant Isolation**: Automatically namespaces idempotency keys per user/tenant (`X-User-ID`, `X-Tenant-ID`, `Authorization`, or custom extractors) to prevent key collision across distinct users.
- 🔒 **In-Flight Lock Synchronization**: Concurrent retries wait for the primary execution to finish, receiving the computed response seamlessly.
- 🔍 **Fingerprint Mismatch Protection**: SHA-256 request payload verification prevents key reuse across different bodies or routes.
- ⚙️ **Configurable Failure Policy**: Caches 2xx, 3xx, and 4xx responses while leaving 5xx server failures eligible for re-execution.
- 🧹 **Bounded Storage**: Integrated LRU capacity eviction and TTL background ticker cleanup prevent memory leaks.
- ⚡ **Zero External Dependencies**: Built strictly using Go stdlib (`net/http`, `sync`, `crypto/sha256`).
- 🏎️ **Concurrency Safe**: Clean under `go test -v -race ./...`.

## Quick Start

```go
package main

import (
	"net/http"
	"vectorshift"
)

func main() {
	// Initialize middleware with custom multi-user extractor
	mw := idempotency.New(
		idempotency.WithTenantExtractor(func(r *http.Request) string {
			return r.Header.Get("X-User-ID")
		}),
	)
	defer mw.Store().Close()

	mux := http.NewServeMux()
	mux.HandleFunc("/api/charge", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
		w.Write([]byte(`{"status":"charged"}`))
	})

	// Wrap handler
	http.ListenAndServe(":8080", mw.Handler(mux))
}
```

## Running Tests

Run the full test suite with race detector enabled:

```bash
go test -v -race ./...
```

## Running Example Server

```bash
go run example/main.go
```

Then test with cURL:

```bash
# 1. User Alice Request (Executes handler -> 201 Created)
curl -i -X POST http://localhost:8080/api/orders \
  -H "Idempotency-Key: test-key-100" \
  -H "X-User-ID: alice" \
  -H "Content-Type: application/json" \
  -d '{"customer_id":"cust_123","amount":99.9,"item":"keyboard"}'

# 2. User Alice Duplicate Retry (Replayed instantly -> 201 Created with Idempotency-Replayed: true)
curl -i -X POST http://localhost:8080/api/orders \
  -H "Idempotency-Key: test-key-100" \
  -H "X-User-ID: alice" \
  -H "Content-Type: application/json" \
  -d '{"customer_id":"cust_123","amount":99.9,"item":"keyboard"}'

# 3. User Bob Request with SAME key (Isolated per user -> 201 Created independently)
curl -i -X POST http://localhost:8080/api/orders \
  -H "Idempotency-Key: test-key-100" \
  -H "X-User-ID: bob" \
  -H "Content-Type: application/json" \
  -d '{"customer_id":"cust_456","amount":49.9,"item":"mouse"}'
```

## Design Notes

For deep-dive documentation on design choices, trade-offs, and rejected alternatives, see [DESIGN.md](DESIGN.md).
