package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"
)

type FallbackFunc func(w http.ResponseWriter, r *http.Request)

type RouteConfig struct {
	CircuitBreaker *CircuitBreaker
	Fallback       FallbackFunc
	Timeout        time.Duration
}

type CircuitBreakerMiddleware struct {
	routes       map[string]*RouteConfig
	mu           sync.RWMutex
	eventLogger  func(CircuitEvent)
}

func NewCircuitBreakerMiddleware() *CircuitBreakerMiddleware {
	return &CircuitBreakerMiddleware{
		routes: make(map[string]*RouteConfig),
	}
}

func (m *CircuitBreakerMiddleware) SetEventLogger(logger func(CircuitEvent)) {
	m.eventLogger = logger
}

func (m *CircuitBreakerMiddleware) RegisterRoute(method, path string, config RouteConfig) {
	key := m.routeKey(method, path)
	m.mu.Lock()
	defer m.mu.Unlock()

	if config.Timeout <= 0 {
		config.Timeout = 5 * time.Second
	}

	if config.CircuitBreaker != nil && m.eventLogger != nil {
		config.CircuitBreaker.SetEventLogger(m.eventLogger)
	}

	m.routes[key] = &config
}

func (m *CircuitBreakerMiddleware) routeKey(method, path string) string {
	return strings.ToUpper(method) + " " + path
}

func (m *CircuitBreakerMiddleware) getRouteConfig(r *http.Request) *RouteConfig {
	m.mu.RLock()
	defer m.mu.RUnlock()

	key := m.routeKey(r.Method, r.URL.Path)
	if config, ok := m.routes[key]; ok {
		return config
	}
	return nil
}

func (m *CircuitBreakerMiddleware) Handler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		config := m.getRouteConfig(r)
		if config == nil || config.CircuitBreaker == nil {
			next.ServeHTTP(w, r)
			return
		}

		cb := config.CircuitBreaker

		if !cb.Allow() {
			if config.Fallback != nil {
				config.Fallback(w, r)
			} else {
				DefaultFallback(w, r)
			}
			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), config.Timeout)
		defer cancel()

		r = r.WithContext(ctx)

		done := make(chan bool, 1)
		panicked := make(chan bool, 1)

		rw := &statusRecorder{ResponseWriter: w, status: http.StatusOK}

		go func() {
			defer func() {
				if rec := recover(); rec != nil {
					panicked <- true
				}
			}()
			next.ServeHTTP(rw, r)
			done <- true
		}()

		select {
		case <-ctx.Done():
			cb.RecordTimeout()
			if config.Fallback != nil {
				config.Fallback(w, r)
			} else {
				TimeoutFallback(w, r)
			}
			return
		case <-panicked:
			cb.RecordFailure()
			if config.Fallback != nil {
				config.Fallback(w, r)
			} else {
				DefaultFallback(w, r)
			}
			return
		case <-done:
			if rw.status >= 500 {
				cb.RecordFailure()
			} else {
				cb.RecordSuccess()
			}
			return
		}
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func DefaultFallback(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusServiceUnavailable)
	json.NewEncoder(w).Encode(map[string]interface{}{
		"error":   "Service Unavailable",
		"message": "Circuit breaker is open",
		"path":    r.URL.Path,
	})
}

func TimeoutFallback(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusGatewayTimeout)
	json.NewEncoder(w).Encode(map[string]interface{}{
		"error":   "Gateway Timeout",
		"message": "Request timeout",
		"path":    r.URL.Path,
	})
}

func CacheFallback(cachedData interface{}) FallbackFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.Header().Set("X-Cache", "HIT-FALLBACK")
		json.NewEncoder(w).Encode(cachedData)
	}
}

func ErrorFallback(statusCode int, message string) FallbackFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(statusCode)
		json.NewEncoder(w).Encode(map[string]interface{}{
			"error":   http.StatusText(statusCode),
			"message": message,
		})
	}
}

func (m *CircuitBreakerMiddleware) ListCircuitBreakers() []map[string]interface{} {
	m.mu.RLock()
	defer m.mu.RUnlock()

	result := make([]map[string]interface{}, 0, len(m.routes))
	for key, config := range m.routes {
		if config.CircuitBreaker == nil {
			continue
		}
		cb := config.CircuitBreaker
		metrics := cb.Metrics()
		result = append(result, map[string]interface{}{
			"name":       cb.Name(),
			"route":      key,
			"state":      cb.State().String(),
			"error_rate": fmt.Sprintf("%.2f%%", cb.ErrorRate()*100),
			"metrics": map[string]interface{}{
				"total":    metrics.TotalRequests,
				"success":  metrics.SuccessRequests,
				"failure":  metrics.FailureRequests,
				"timeout":  metrics.TimeoutRequests,
			},
			"config": map[string]interface{}{
				"error_threshold":   fmt.Sprintf("%.2f%%", cb.errorThreshold*100),
				"open_timeout":      cb.openTimeout.String(),
				"window_size":       cb.windowSize,
				"bucket_duration":   cb.bucketDuration.String(),
			},
		})
	}
	return result
}

func (m *CircuitBreakerMiddleware) GetCircuitBreaker(name string) *CircuitBreaker {
	m.mu.RLock()
	defer m.mu.RUnlock()

	for _, config := range m.routes {
		if config.CircuitBreaker != nil && config.CircuitBreaker.Name() == name {
			return config.CircuitBreaker
		}
	}
	return nil
}
