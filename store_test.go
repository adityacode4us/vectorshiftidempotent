package idempotency

import (
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"
)

func TestStore_BasicAcquireAndCommit(t *testing.T) {
	store := NewStore(1*time.Hour, 10, 1*time.Minute)
	defer store.Close()

	key := "key-1"
	fp := "fp-1"

	res := store.AcquireOrLookup(key, fp)
	if res.State != StateNotFound {
		t.Fatalf("expected StateNotFound, got %v", res.State)
	}

	resp := &CachedResponse{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       []byte(`{"status":"success"}`),
	}
	store.Commit(key, resp)

	res2 := store.AcquireOrLookup(key, fp)
	if res2.State != StateCompleted {
		t.Fatalf("expected StateCompleted, got %v", res2.State)
	}
	if string(res2.Response.Body) != `{"status":"success"}` {
		t.Fatalf("unexpected body: %s", string(res2.Response.Body))
	}
}

func TestStore_LRUEviction(t *testing.T) {
	capacity := 3
	store := NewStore(1*time.Hour, capacity, 1*time.Minute)
	defer store.Close()

	// Fill to capacity
	for i := 1; i <= 3; i++ {
		key := fmt.Sprintf("key-%d", i)
		fp := fmt.Sprintf("fp-%d", i)
		res := store.AcquireOrLookup(key, fp)
		if res.State != StateNotFound {
			t.Fatalf("expected StateNotFound for key %s", key)
		}
		store.Commit(key, &CachedResponse{StatusCode: 200, Body: []byte(key)})
	}

	if store.Size() != 3 {
		t.Fatalf("expected store size 3, got %d", store.Size())
	}

	// Access key-1 to make it recently used (key-2 becomes oldest)
	_ = store.AcquireOrLookup("key-1", "fp-1")

	// Add key-4 -> should evict key-2
	res := store.AcquireOrLookup("key-4", "fp-4")
	if res.State != StateNotFound {
		t.Fatalf("expected StateNotFound for key-4")
	}
	store.Commit("key-4", &CachedResponse{StatusCode: 200, Body: []byte("key-4")})

	// Key-2 should be evicted (StateNotFound)
	resKey2 := store.AcquireOrLookup("key-2", "fp-2")
	if resKey2.State != StateNotFound {
		t.Fatalf("expected key-2 to be evicted, got state %v", resKey2.State)
	}

	// Key-1 should still exist
	resKey1 := store.AcquireOrLookup("key-1", "fp-1")
	if resKey1.State != StateCompleted {
		t.Fatalf("expected key-1 to still exist, got state %v", resKey1.State)
	}
}

func TestStore_TTLExpiration(t *testing.T) {
	shortTTL := 50 * time.Millisecond
	store := NewStore(shortTTL, 10, 100*time.Millisecond)
	defer store.Close()

	key := "key-ttl"
	fp := "fp-ttl"

	store.AcquireOrLookup(key, fp)
	store.Commit(key, &CachedResponse{StatusCode: 200, Body: []byte("ttl-test")})

	res := store.AcquireOrLookup(key, fp)
	if res.State != StateCompleted {
		t.Fatalf("expected StateCompleted before expiration")
	}

	// Wait for TTL to pass
	time.Sleep(70 * time.Millisecond)

	resAfter := store.AcquireOrLookup(key, fp)
	if resAfter.State != StateNotFound {
		t.Fatalf("expected StateNotFound after TTL expiration, got %v", resAfter.State)
	}
}

func TestStore_ConcurrencyRace(t *testing.T) {
	store := NewStore(1*time.Hour, 100, 1*time.Minute)
	defer store.Close()

	var wg sync.WaitGroup
	goroutines := 50

	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			key := fmt.Sprintf("key-%d", id%5) // high key overlap
			fp := fmt.Sprintf("fp-%d", id%5)

			res := store.AcquireOrLookup(key, fp)
			if res.State == StateNotFound {
				time.Sleep(1 * time.Millisecond)
				store.Commit(key, &CachedResponse{StatusCode: 200, Body: []byte("ok")})
			} else if res.State == StateInFlight {
				<-res.Done
			}
		}(i)
	}

	wg.Wait()
}
