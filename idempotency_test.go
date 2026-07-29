package idempotency

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestIdempotency_BasicReplay(t *testing.T) {
	var executions int32

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&executions, 1)
		w.Header().Set("Custom-Header", "test-val")
		w.WriteHeader(http.StatusCreated)
		w.Write([]byte(`{"order_id":"12345"}`))
	})

	mw := New()
	defer mw.Store().Close()
	ts := httptest.Server(mw.Handler(handler))

	reqBody := `{"amount":100,"item":"widget"}`
	key := "idem-key-001"

	// Request 1
	req1 := httptest.NewRequest(http.MethodPost, "/orders", bytes.NewBufferString(reqBody))
	req1.Header.Set("Idempotency-Key", key)
	rec1 := httptest.NewRecorder()
	ts.ServeHTTP(rec1, req1)

	if rec1.Code != http.StatusCreated {
		t.Fatalf("expected status 201, got %d", rec1.Code)
	}
	if rec1.Header().Get("Custom-Header") != "test-val" {
		t.Fatalf("expected Custom-Header test-val")
	}
	if rec1.Header().Get("Idempotency-Replayed") != "" {
		t.Fatalf("first request should not have Idempotency-Replayed header")
	}
	if rec1.Body.String() != `{"order_id":"12345"}` {
		t.Fatalf("unexpected body: %s", rec1.Body.String())
	}

	// Request 2 (Duplicate Retry)
	req2 := httptest.NewRequest(http.MethodPost, "/orders", bytes.NewBufferString(reqBody))
	req2.Header.Set("Idempotency-Key", key)
	rec2 := httptest.NewRecorder()
	ts.ServeHTTP(rec2, req2)

	if rec2.Code != http.StatusCreated {
		t.Fatalf("expected status 201 on replay, got %d", rec2.Code)
	}
	if rec2.Header().Get("Idempotency-Replayed") != "true" {
		t.Fatalf("expected Idempotency-Replayed header on retry")
	}
	if rec2.Body.String() != `{"order_id":"12345"}` {
		t.Fatalf("unexpected body on replay: %s", rec2.Body.String())
	}

	if atomic.LoadInt32(&executions) != 1 {
		t.Fatalf("expected handler to execute exactly once, executed %d times", executions)
	}
}

func TestIdempotency_MultiUserTenantIsolation(t *testing.T) {
	var executions int32

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&executions, 1)
		user := r.Header.Get("X-User-ID")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("response_for_" + user))
	})

	mw := New()
	defer mw.Store().Close()

	sharedKey := "common-key-999"

	// User A request
	reqA := httptest.NewRequest(http.MethodPost, "/action", bytes.NewBufferString(`{"data":"A"}`))
	reqA.Header.Set("Idempotency-Key", sharedKey)
	reqA.Header.Set("X-User-ID", "user_alice")
	recA := httptest.NewRecorder()
	mw.Handler(handler).ServeHTTP(recA, reqA)

	if recA.Code != http.StatusOK {
		t.Fatalf("user Alice failed: %d", recA.Code)
	}
	if recA.Body.String() != "response_for_user_alice" {
		t.Fatalf("unexpected response for Alice: %s", recA.Body.String())
	}

	// User B request with SAME key and DIFFERENT user ID and DIFFERENT body payload
	reqB := httptest.NewRequest(http.MethodPost, "/action", bytes.NewBufferString(`{"data":"B"}`))
	reqB.Header.Set("Idempotency-Key", sharedKey)
	reqB.Header.Set("X-User-ID", "user_bob")
	recB := httptest.NewRecorder()
	mw.Handler(handler).ServeHTTP(recB, reqB)

	// Because of user isolation, Bob's request is NOT treated as a fingerprint mismatch or key conflict!
	if recB.Code != http.StatusOK {
		t.Fatalf("user Bob request failed with status %d, expected 200 due to user isolation", recB.Code)
	}
	if recB.Body.String() != "response_for_user_bob" {
		t.Fatalf("unexpected response for Bob: %s", recB.Body.String())
	}

	if atomic.LoadInt32(&executions) != 2 {
		t.Fatalf("expected 2 handler executions for 2 distinct users, got %d", executions)
	}
}

func TestIdempotency_MissingKeyPassThrough(t *testing.T) {
	var executions int32

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&executions, 1)
		w.WriteHeader(http.StatusOK)
	})

	mw := New()
	defer mw.Store().Close()

	// 3 requests without Idempotency-Key header
	for i := 0; i < 3; i++ {
		req := httptest.NewRequest(http.MethodPost, "/orders", nil)
		rec := httptest.NewRecorder()
		mw.Handler(handler).ServeHTTP(rec, req)
	}

	if atomic.LoadInt32(&executions) != 3 {
		t.Fatalf("expected 3 executions for requests without key, got %d", executions)
	}
}

func TestIdempotency_FingerprintMismatch(t *testing.T) {
	mw := New()
	defer mw.Store().Close()

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok"))
	})

	key := "key-mismatch"

	// First request with payload A
	req1 := httptest.NewRequest(http.MethodPost, "/payment", bytes.NewBufferString(`{"amount":10}`))
	req1.Header.Set("Idempotency-Key", key)
	rec1 := httptest.NewRecorder()
	mw.Handler(handler).ServeHTTP(rec1, req1)

	if rec1.Code != http.StatusOK {
		t.Fatalf("first request failed: %d", rec1.Code)
	}

	// Second request with SAME key but DIFFERENT payload B
	req2 := httptest.NewRequest(http.MethodPost, "/payment", bytes.NewBufferString(`{"amount":9999}`))
	req2.Header.Set("Idempotency-Key", key)
	rec2 := httptest.NewRecorder()
	mw.Handler(handler).ServeHTTP(rec2, req2)

	if rec2.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 Bad Request for fingerprint mismatch, got %d", rec2.Code)
	}
}

func TestIdempotency_5xxServerErrorsNotCached(t *testing.T) {
	var executions int32

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count := atomic.AddInt32(&executions, 1)
		if count == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			w.Write([]byte("internal database error"))
			return
		}
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("recovered and processed"))
	})

	mw := New()
	defer mw.Store().Close()

	key := "key-5xx"

	// First call -> fails with 500
	req1 := httptest.NewRequest(http.MethodPost, "/charge", bytes.NewBufferString(`{"id":1}`))
	req1.Header.Set("Idempotency-Key", key)
	rec1 := httptest.NewRecorder()
	mw.Handler(handler).ServeHTTP(rec1, req1)

	if rec1.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 on first call, got %d", rec1.Code)
	}

	// Retry call -> should re-execute because 500 was NOT cached
	req2 := httptest.NewRequest(http.MethodPost, "/charge", bytes.NewBufferString(`{"id":1}`))
	req2.Header.Set("Idempotency-Key", key)
	rec2 := httptest.NewRecorder()
	mw.Handler(handler).ServeHTTP(rec2, req2)

	if rec2.Code != http.StatusOK {
		t.Fatalf("expected 200 on retry call, got %d", rec2.Code)
	}
	if rec2.Body.String() != "recovered and processed" {
		t.Fatalf("unexpected body on retry: %s", rec2.Body.String())
	}
	if atomic.LoadInt32(&executions) != 2 {
		t.Fatalf("expected handler to re-execute on 500 retry, total executions: %d", executions)
	}
}

func TestIdempotency_4xxClientErrorsCached(t *testing.T) {
	var executions int32

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&executions, 1)
		w.WriteHeader(http.StatusNotFound)
		w.Write([]byte("user not found"))
	})

	mw := New()
	defer mw.Store().Close()

	key := "key-4xx"

	// Call 1 -> returns 404
	req1 := httptest.NewRequest(http.MethodPost, "/lookup", bytes.NewBufferString(`{"user_id":99}`))
	req1.Header.Set("Idempotency-Key", key)
	rec1 := httptest.NewRecorder()
	mw.Handler(handler).ServeHTTP(rec1, req1)

	if rec1.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", rec1.Code)
	}

	// Call 2 -> should replay cached 404 without executing handler again
	req2 := httptest.NewRequest(http.MethodPost, "/lookup", bytes.NewBufferString(`{"user_id":99}`))
	req2.Header.Set("Idempotency-Key", key)
	rec2 := httptest.NewRecorder()
	mw.Handler(handler).ServeHTTP(rec2, req2)

	if rec2.Code != http.StatusNotFound {
		t.Fatalf("expected cached 404, got %d", rec2.Code)
	}
	if rec2.Header().Get("Idempotency-Replayed") != "true" {
		t.Fatalf("expected Idempotency-Replayed header for 4xx cache replay")
	}
	if atomic.LoadInt32(&executions) != 1 {
		t.Fatalf("4xx response should be cached, handler executed %d times", executions)
	}
}

func TestIdempotency_ConcurrentDuplicateRequests(t *testing.T) {
	var executions int32

	// Handler takes 50ms to complete
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&executions, 1)
		time.Sleep(50 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"status":"concurrent_success"}`))
	})

	mw := New()
	defer mw.Store().Close()

	key := "key-concurrent-123"
	reqBody := `{"action":"transfer","amount":500}`

	var wg sync.WaitGroup
	workers := 15
	responses := make([]*httptest.ResponseRecorder, workers)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			req := httptest.NewRequest(http.MethodPost, "/transfer", bytes.NewBufferString(reqBody))
			req.Header.Set("Idempotency-Key", key)
			rec := httptest.NewRecorder()
			mw.Handler(handler).ServeHTTP(rec, req)
			responses[idx] = rec
		}(i)
	}

	wg.Wait()

	// Every single worker must receive 200 OK and exact identical body
	for i, rec := range responses {
		if rec.Code != http.StatusOK {
			t.Fatalf("worker %d got status %d, expected 200", i, rec.Code)
		}
		if rec.Body.String() != `{"status":"concurrent_success"}` {
			t.Fatalf("worker %d got body %s", i, rec.Body.String())
		}
	}

	if atomic.LoadInt32(&executions) != 1 {
		t.Fatalf("expected handler to execute exactly 1 time across all concurrent requests, executed %d times", executions)
	}
}

func TestIdempotency_InFlightAbortAllowsWaitingRequestToExecute(t *testing.T) {
	var executions int32

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count := atomic.AddInt32(&executions, 1)
		if count == 1 {
			time.Sleep(30 * time.Millisecond)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("worker2_success"))
	})

	mw := New()
	defer mw.Store().Close()

	key := "key-abort-takeover"
	reqBody := `{"task":"run"}`

	var wg sync.WaitGroup
	wg.Add(2)

	var rec1, rec2 *httptest.ResponseRecorder

	go func() {
		defer wg.Done()
		req := httptest.NewRequest(http.MethodPost, "/task", bytes.NewBufferString(reqBody))
		req.Header.Set("Idempotency-Key", key)
		rec1 = httptest.NewRecorder()
		mw.Handler(handler).ServeHTTP(rec1, req)
	}()

	// Small delay to ensure worker 1 acquires in-flight lock first
	time.Sleep(5 * time.Millisecond)

	go func() {
		defer wg.Done()
		req := httptest.NewRequest(http.MethodPost, "/task", bytes.NewBufferString(reqBody))
		req.Header.Set("Idempotency-Key", key)
		rec2 = httptest.NewRecorder()
		mw.Handler(handler).ServeHTTP(rec2, req2)
	}()

	wg.Wait()

	// Worker 1 failed with 500
	if rec1.Code != http.StatusInternalServerError {
		t.Fatalf("worker 1 expected 500, got %d", rec1.Code)
	}

	// Worker 2 waited, took over execution when 1 aborted, and succeeded with 200
	if rec2.Code != http.StatusOK {
		t.Fatalf("worker 2 expected 200 takeover, got %d", rec2.Code)
	}
	if rec2.Body.String() != "worker2_success" {
		t.Fatalf("worker 2 unexpected body: %s", rec2.Body.String())
	}
}

// Helper to drain body safely
func readBody(r io.Reader) string {
	b, _ := io.ReadAll(r)
	return string(b)
}
