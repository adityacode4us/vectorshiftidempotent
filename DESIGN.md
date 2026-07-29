# Idempotency Key Middleware — Design & Architectural Decisions

This document details the architectural choices, trade-offs, and rejected alternatives for the Go stdlib `Idempotency-Key` HTTP middleware.

---

## 1. Multi-User & Multi-Tenant Key Isolation

### Decision
In multi-user APIs, two different users (e.g. Alice and Bob) could independently send requests with identical `Idempotency-Key: key-123`. If keys are globally shared in a single map, Bob would either hit a **Fingerprint Mismatch (`400 Bad Request`)** or receive Alice's cached response, causing cross-tenant data corruption or key collision conflicts.

To solve this, the middleware implements **Scoped Key Namespacing**:
$$\text{ScopedKey} = \text{TenantID} + \text{":"} + \text{IdempotencyKey}$$

- By default, the middleware automatically extracts tenant/user identifiers from HTTP headers (`X-User-ID`, `X-Tenant-ID`, or `Authorization`).
- Developers can configure custom user extraction functions using `WithTenantExtractor(fn)`.

### Rejected Alternative: Global Un-Scoped Keys
- **Description**: Store keys directly by the `Idempotency-Key` header without user scoping.
- **Why Rejected**: Causes security vulnerabilities and key collisions across distinct API clients. If User A uses key `"1"` for an order of $10 and User B uses key `"1"` for an order of $50, User B gets rejected with `400 Bad Request` or receives User A's cached response.

---

## 2. In-Flight Retries (Concurrent Duplicate Requests)

### Decision
When a retry arrives while a request with the same `Idempotency-Key` is still executing, the retry **waits** for the primary request to finish using a Go channel signal (`chan struct{}`). 

- If the primary execution succeeds, the waiting retry reads the cached response and returns it immediately.
- If the primary execution aborts (5xx error or panic), the waiting retry takes over as the primary execution.
- If the wait exceeds `InFlightTimeout` or the client context is canceled, the waiting request receives `409 Conflict` with a `Retry-After: 1` header.

```
Request 1 (t=0)  ──► [Acquire Lock] ───────► Executing Handler ────────► [Commit & Close Done] ──► Return 201
Request 2 (t=1)  ──► [Acquire Lock] ──► Waiting on <-done ─────────────────────────────────────► Replay 201
```

### Rejected Alternative: Instant 409 Conflict Rejection
- **Description**: Immediately return `409 Conflict` to any retry arriving while the first execution is in progress.
- **Why Rejected**: In distributed systems, client retry loops (e.g., twin request execution, network jitter, or client timeouts) frequently send duplicate requests within milliseconds of each other. Returning 409 forces complex retry-backoff logic onto every client SDK. Waiting until primary completion allows retries to complete cleanly without client-side error handling.

---

## 3. Request Fingerprint Mismatch Detection

### Decision
A key uniquely identifies a specific intent. We compute a cryptographic SHA-256 digest of:
$$\text{Digest} = \text{SHA256}(\text{Method} + \text{":"} + \text{Path} + \text{"?"} + \text{Query} + \text{Body})$$

If a request arrives with an existing `Idempotency-Key` (under the same tenant scope) but a different fingerprint, the middleware rejects it immediately with **`400 Bad Request`** (`Idempotency-Key payload mismatch`).

### Rejected Alternative: Overwriting Cache or Ignoring Payload Mismatch
- **Description**: Treat the key as an arbitrary ID and either overwrite the existing response or return the cached response regardless of payload differences.
- **Why Rejected**: Suppressing payload differences creates severe data corruption risks (e.g., transferring $1,000 to Alice vs $1,000 to Bob under the same key). Rejecting mismatches enforces strict API safety.

---

## 4. Failure Replay vs. Re-Execution Policy

### Decision
- **Replayed (Cached)**: Successful responses (`2xx`), redirects (`3xx`), and business client errors (`4xx`). Client errors (such as `404 Not Found` or `400 Bad Request`) represent deterministic outcomes of the given input.
- **Allowed Re-Execution (Aborted)**: Server errors (`5xx`), handler panics, and client disconnects/context cancellations. The key is aborted and removed from the in-flight store, permitting subsequent retries to execute afresh.

### Rejected Alternative: Caching 5xx Server Failures
- **Description**: Cache any HTTP response regardless of status code.
- **Why Rejected**: Transient server faults (e.g., database deadlock, upstream timeout, 503 unavailable) should be retried. Caching a 500 status code permanently prevents the client from completing their mutation even after the underlying server issue is resolved.

---

## 5. Memory Bounding & Key Eviction

### Decision
To operate safely on a single node without OOM risks, storage combines:
1. **LRU Eviction**: Doubly-linked list + map providing $O(1)$ capacity bounding (`maxCapacity`, default 10,000 entries).
2. **TTL Expiration**: Fixed lifespan (`ttl`, default 24 hours).
3. **Background Ticker Cleanup**: Periodically purges stale entries to release memory even when traffic is idle.

### Rejected Alternative: Passive Lazy Deletion / Unbounded Map
- **Description**: Only delete expired keys when accessed, or allow map growth without a max capacity limit.
- **Why Rejected**: Under high key cardinality (e.g., malicious client flooding unique UUIDs), memory usage grows unbounded. Passive deletion fails to reclaim memory for keys that are never retried.

---

## 6. Requests Without an Idempotency-Key

### Decision
Requests lacking the `Idempotency-Key` header bypass the middleware completely and pass directly to the wrapped `http.Handler`.

### Rejected Alternative: Auto-Generating Keys or Mandatory Rejection
- **Description**: Reject requests missing a key with `400 Bad Request`, or generate a server-side UUID key.
- **Why Rejected**: Not all endpoint callers opt into idempotency guarantees. Automatically generating keys server-side is useless because the client wouldn't know the generated key to retry with.

---

## Multi-Node & Distributed Architecture (Future Extensions)

When transitioning from single-node in-memory to distributed multi-node infrastructure:

1. **Distributed Locking**: Replace in-memory channels with Redis `SET key fp NX PX 30000` or PostgreSQL advisory locks.
2. **Distributed Storage**: Store completed responses in Redis, DynamoDB, or PostgreSQL with native TTL support.
3. **The Double-Commit Problem**: If the business handler completes (e.g. database order created) but the server crashes before writing to Redis:
   - *Solution*: Include the idempotency record update inside the primary database ACID transaction (Transactional Outbox Pattern).
