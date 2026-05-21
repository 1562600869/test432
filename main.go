package main

import (
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"strings"
	"time"
)

func main() {
	mux := http.NewServeMux()

	cbMiddleware := NewCircuitBreakerMiddleware()

	cbMiddleware.SetEventLogger(func(event CircuitEvent) {
		log.Printf("[CIRCUIT EVENT] %s: %s -> %s (Reason: %s) at %s",
			event.Name,
			event.From,
			event.To,
			event.Reason,
			event.Timestamp.Format(time.RFC3339),
		)
	})

	usersCB := NewCircuitBreaker(CircuitBreakerConfig{
		Name:             "users-api",
		WindowSize:       10,
		BucketDuration:   time.Second,
		OpenTimeout:      30 * time.Second,
		HalfOpenMaxCalls: 5,
		ErrorThreshold:   0.5,
	})

	cbMiddleware.RegisterRoute("GET", "/api/users", RouteConfig{
		CircuitBreaker: usersCB,
		Fallback: CacheFallback(map[string]interface{}{
			"data": []map[string]interface{}{
				{"id": 1, "name": "Cached User 1"},
				{"id": 2, "name": "Cached User 2"},
			},
			"note": "This is cached data from fallback",
		}),
		Timeout: 2 * time.Second,
	})

	ordersCB := NewCircuitBreaker(CircuitBreakerConfig{
		Name:             "orders-api",
		WindowSize:       10,
		BucketDuration:   time.Second,
		OpenTimeout:      15 * time.Second,
		HalfOpenMaxCalls: 3,
		ErrorThreshold:   0.3,
	})

	cbMiddleware.RegisterRoute("GET", "/api/orders", RouteConfig{
		CircuitBreaker: ordersCB,
		Fallback:       ErrorFallback(http.StatusServiceUnavailable, "Order service is temporarily unavailable"),
		Timeout:        3 * time.Second,
	})

	healthCB := NewCircuitBreaker(CircuitBreakerConfig{
		Name:             "health-api",
		WindowSize:       5,
		BucketDuration:   2 * time.Second,
		OpenTimeout:      10 * time.Second,
		HalfOpenMaxCalls: 2,
		ErrorThreshold:   0.6,
	})

	cbMiddleware.RegisterRoute("GET", "/api/health", RouteConfig{
		CircuitBreaker: healthCB,
		Fallback:       DefaultFallback,
		Timeout:        1 * time.Second,
	})

	mux.HandleFunc("GET /api/users", func(w http.ResponseWriter, r *http.Request) {
		if rand.Float32() < 0.3 {
			time.Sleep(3 * time.Second)
		}
		if rand.Float32() < 0.4 {
			w.WriteHeader(http.StatusInternalServerError)
			json.NewEncoder(w).Encode(map[string]string{"error": "Database error"})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"data": []map[string]interface{}{
				{"id": 1, "name": "Alice", "email": "alice@example.com"},
				{"id": 2, "name": "Bob", "email": "bob@example.com"},
			},
		})
	})

	mux.HandleFunc("GET /api/orders", func(w http.ResponseWriter, r *http.Request) {
		if rand.Float32() < 0.5 {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"orders": []map[string]interface{}{
				{"id": 1001, "total": 99.99, "status": "shipped"},
				{"id": 1002, "total": 149.99, "status": "processing"},
			},
		})
	})

	mux.HandleFunc("GET /api/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{
			"status": "healthy",
			"time":   time.Now().Format(time.RFC3339),
		})
	})

	adminHandler := NewAdminHandler(cbMiddleware)
	mux.Handle("/circuit-breakers", adminHandler)
	mux.Handle("/circuit-breakers/", adminHandler)

	finalHandler := cbMiddleware.Handler(mux)

	separator := strings.Repeat("=", 60)
	fmt.Println(separator)
	fmt.Println("Circuit Breaker Framework Demo")
	fmt.Println(separator)
	fmt.Println("Server starting on :8080")
	fmt.Println("")
	fmt.Println("Test Endpoints:")
	fmt.Println("  GET /api/users     - Users API with 30% chance of timeout, 40% error")
	fmt.Println("  GET /api/orders    - Orders API with 50% error rate")
	fmt.Println("  GET /api/health    - Health check API")
	fmt.Println("")
	fmt.Println("Management Endpoints:")
	fmt.Println("  GET /circuit-breakers                     - List all circuit breakers")
	fmt.Println("  PUT /circuit-breakers/:name/state         - Force set state")
	fmt.Println("    Example body: {\"state\": \"open\"}")
	fmt.Println("")
	fmt.Println("Press Ctrl+C to stop")
	fmt.Println(separator)

	log.Fatal(http.ListenAndServe(":8080", finalHandler))
}
