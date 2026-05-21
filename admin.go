package main

import (
	"encoding/json"
	"net/http"
	"strings"
)

type AdminHandler struct {
	middleware *CircuitBreakerMiddleware
}

func NewAdminHandler(middleware *CircuitBreakerMiddleware) *AdminHandler {
	return &AdminHandler{middleware: middleware}
}

func (h *AdminHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/circuit-breakers")
	if path == "" || path == "/" {
		if r.Method == http.MethodGet {
			h.ListCircuitBreakers(w, r)
			return
		}
	}

	if strings.HasPrefix(path, "/") {
		parts := strings.Split(strings.TrimPrefix(path, "/"), "/")
		if len(parts) >= 2 && parts[1] == "state" {
			if r.Method == http.MethodPut {
				h.SetCircuitBreakerState(w, r, parts[0])
				return
			}
		}
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusMethodNotAllowed)
	json.NewEncoder(w).Encode(map[string]string{"error": "Method not allowed"})
}

func (h *AdminHandler) ListCircuitBreakers(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]interface{}{
		"circuit_breakers": h.middleware.ListCircuitBreakers(),
	})
}

type setStateRequest struct {
	State string `json:"state"`
}

func (h *AdminHandler) SetCircuitBreakerState(w http.ResponseWriter, r *http.Request, name string) {
	var req setStateRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		json.NewEncoder(w).Encode(map[string]string{"error": "Invalid request body"})
		return
	}

	cb := h.middleware.GetCircuitBreaker(name)
	if cb == nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		json.NewEncoder(w).Encode(map[string]string{"error": "Circuit breaker not found"})
		return
	}

	var state State
	switch strings.ToLower(req.State) {
	case "closed":
		state = Closed
	case "open":
		state = Open
	case "halfopen", "half_open":
		state = HalfOpen
	default:
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		json.NewEncoder(w).Encode(map[string]string{
			"error": "Invalid state. Must be one of: closed, open, halfopen",
		})
		return
	}

	cb.ForceSetState(state)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]interface{}{
		"name":    name,
		"state":   state.String(),
		"message": "Circuit breaker state updated",
	})
}
