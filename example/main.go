package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sync/atomic"
	"time"

	"vectorshift"
)

type OrderRequest struct {
	CustomerID string  `json:"customer_id"`
	Amount     float64 `json:"amount"`
	Item       string  `json:"item"`
}

type OrderResponse struct {
	OrderID   string    `json:"order_id"`
	Status    string    `json:"status"`
	CreatedAt time.Time `json:"created_at"`
}

var orderCounter int64

func main() {
	// Initialize idempotency middleware
	idempotencyMW := idempotency.New(
		idempotency.WithInFlightTimeout(5 * time.Second),
	)
	defer idempotencyMW.Store().Close()

	mux := http.NewServeMux()

	// Business Handler
	mux.HandleFunc("/api/orders", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
			return
		}

		var req OrderRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid JSON body", http.StatusBadRequest)
			return
		}

		// Simulate slow payment gateway processing
		log.Printf("Executing order payment handler for customer: %s...", req.CustomerID)
		time.Sleep(300 * time.Millisecond)

		id := atomic.AddInt64(&orderCounter, 1)
		resp := OrderResponse{
			OrderID:   fmt.Sprintf("ORD-%05d", id),
			Status:    "CONFIRMED",
			CreatedAt: time.Now(),
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		json.NewEncoder(w).Encode(resp)
	})

	// Wrap entire mux with idempotency middleware
	handler := idempotencyMW.Handler(mux)

	port := ":8080"
	log.Printf("Idempotency HTTP Example Server listening on http://localhost%s", port)
	log.Println("Try sending POST requests with an Idempotency-Key header:")
	log.Println(`curl -X POST http://localhost:8080/api/orders -H "Idempotency-Key: test-key-1" -H "Content-Type: application/json" -d '{"customer_id":"cust_123","amount":99.9, "item":"keyboard"}'`)

	if err := http.ListenAndServe(port, handler); err != nil {
		log.Fatalf("Server stopped: %v", err)
	}
}
