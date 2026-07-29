package idempotency

import (
	"container/list"
	"net/http"
	"sync"
	"time"
)

// CachedResponse holds the HTTP response metadata and body.
type CachedResponse struct {
	StatusCode int
	Header     http.Header
	Body       []byte
}

// Clone returns a deep copy of the CachedResponse to ensure thread-safety across callers.
func (c *CachedResponse) Clone() *CachedResponse {
	if c == nil {
		return nil
	}
	h := make(http.Header, len(c.Header))
	for k, v := range c.Header {
		h[k] = append([]string(nil), v...)
	}
	b := make([]byte, len(c.Body))
	copy(b, c.Body)
	return &CachedResponse{
		StatusCode: c.StatusCode,
		Header:     h,
		Body:       b,
	}
}

// storeEntry represents an item in the store (either completed or currently in-flight).
type storeEntry struct {
	key         string
	fingerprint string
	response    *CachedResponse
	createdAt   time.Time

	// In-flight synchronization
	inFlight bool
	done     chan struct{}

	// Pointer to element in LRU list
	lruElem *list.Element
}

// Store provides a thread-safe, bounded in-memory store with LRU eviction and TTL expiration.
type Store struct {
	mu          sync.Mutex
	ttl         time.Duration
	maxCapacity int
	items       map[string]*storeEntry
	evictList   *list.List
	stopTicker  chan struct{}
	ticker      *time.Ticker
}

// NewStore initializes a Store with the given TTL, maximum capacity, and background cleanup interval.
func NewStore(ttl time.Duration, maxCapacity int, cleanupInterval time.Duration) *Store {
	if ttl <= 0 {
		ttl = 24 * time.Hour
	}
	if maxCapacity <= 0 {
		maxCapacity = 10000
	}
	if cleanupInterval <= 0 {
		cleanupInterval = 1 * time.Minute
	}

	s := &Store{
		ttl:         ttl,
		maxCapacity: maxCapacity,
		items:       make(map[string]*storeEntry),
		evictList:   list.New(),
		stopTicker:  make(chan struct{}),
	}

	s.ticker = time.NewTicker(cleanupInterval)
	go s.bgCleanup()

	return s
}

// Close stops the background eviction ticker.
func (s *Store) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()

	select {
	case <-s.stopTicker:
		// Already stopped
	default:
		close(s.stopTicker)
		if s.ticker != nil {
			s.ticker.Stop()
		}
	}
}

func (s *Store) bgCleanup() {
	for {
		select {
		case <-s.ticker.C:
			s.evictExpired()
		case <-s.stopTicker:
			return
		}
	}
}

func (s *Store) evictExpired() {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	for _, entry := range s.items {
		// Do not evict in-flight entries
		if !entry.inFlight && now.Sub(entry.createdAt) > s.ttl {
			s.removeEntry(entry)
		}
	}
}

func (s *Store) removeEntry(e *storeEntry) {
	delete(s.items, e.key)
	if e.lruElem != nil {
		s.evictList.Remove(e.lruElem)
		e.lruElem = nil
	}
}

func (s *Store) evictOldest() {
	for elem := s.evictList.Back(); elem != nil; elem = elem.Prev() {
		e := elem.Value.(*storeEntry)
		if !e.inFlight {
			s.removeEntry(e)
			return
		}
	}
}

// LookupState represents the status of a key lookup.
type LookupState int

const (
	StateNotFound LookupState = iota
	StateInFlight
	StateCompleted
	StateFingerprintMismatch
)

// LookupResult details the outcome of an AcquireOrLookup operation.
type LookupResult struct {
	State       LookupState
	Response    *CachedResponse
	Fingerprint string
	Done        <-chan struct{}
}

// AcquireOrLookup retrieves an existing entry or marks the key as in-flight for execution.
func (s *Store) AcquireOrLookup(key, fingerprint string) LookupResult {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	entry, exists := s.items[key]

	if exists {
		// Purge if expired
		if !entry.inFlight && now.Sub(entry.createdAt) > s.ttl {
			s.removeEntry(entry)
			exists = false
		}
	}

	if exists {
		if entry.fingerprint != fingerprint {
			return LookupResult{State: StateFingerprintMismatch, Fingerprint: entry.fingerprint}
		}

		if entry.inFlight {
			return LookupResult{State: StateInFlight, Done: entry.done}
		}

		// Update LRU position
		s.evictList.MoveToFront(entry.lruElem)
		return LookupResult{
			State:    StateCompleted,
			Response: entry.response.Clone(),
		}
	}

	// Enforce capacity limit before creating new entry
	if len(s.items) >= s.maxCapacity {
		s.evictOldest()
	}

	// Register new in-flight request
	newEntry := &storeEntry{
		key:         key,
		fingerprint: fingerprint,
		createdAt:   now,
		inFlight:    true,
		done:        make(chan struct{}),
	}
	newEntry.lruElem = s.evictList.PushFront(newEntry)
	s.items[key] = newEntry

	return LookupResult{State: StateNotFound}
}

// Commit stores the completed response for a key and unblocks waiting callers.
func (s *Store) Commit(key string, resp *CachedResponse) {
	s.mu.Lock()
	defer s.mu.Unlock()

	entry, exists := s.items[key]
	if !exists || !entry.inFlight {
		return
	}

	entry.response = resp.Clone()
	entry.inFlight = false
	close(entry.done)
}

// Abort cancels an in-flight entry so subsequent requests can re-execute.
func (s *Store) Abort(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	entry, exists := s.items[key]
	if !exists || !entry.inFlight {
		return
	}

	s.removeEntry(entry)
	close(entry.done)
}

// Size returns the total number of entries currently stored.
func (s *Store) Size() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.items)
}
