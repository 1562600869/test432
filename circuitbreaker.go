package main

import (
	"sync"
	"time"
)

type State int

const (
	Closed State = iota
	Open
	HalfOpen
)

const halfOpenSuccessThreshold = 3

func (s State) String() string {
	switch s {
	case Closed:
		return "Closed"
	case Open:
		return "Open"
	case HalfOpen:
		return "HalfOpen"
	default:
		return "Unknown"
	}
}

type CircuitEvent struct {
	Timestamp time.Time
	Name      string
	From      State
	To        State
	Reason    string
}

type Metrics struct {
	TotalRequests   int64
	SuccessRequests int64
	FailureRequests int64
	TimeoutRequests int64
}

type windowBucket struct {
	success int64
	failure int64
	timeout int64
}

type CircuitBreaker struct {
	name                 string
	state                State
	mu                   sync.Mutex
	window               []windowBucket
	windowSize           int
	bucketDuration       time.Duration
	openTimeout          time.Duration
	halfOpenMaxCalls     int64
	halfOpenCalls        int64
	halfOpenSuccessCount int64
	errorThreshold       float64
	openTime             time.Time
	eventLogger          func(CircuitEvent)
	lastStateChange      time.Time
}

type CircuitBreakerConfig struct {
	Name             string
	WindowSize       int
	BucketDuration   time.Duration
	OpenTimeout      time.Duration
	HalfOpenMaxCalls int64
	ErrorThreshold   float64
}

func NewCircuitBreaker(config CircuitBreakerConfig) *CircuitBreaker {
	if config.WindowSize <= 0 {
		config.WindowSize = 10
	}
	if config.BucketDuration <= 0 {
		config.BucketDuration = time.Second
	}
	if config.OpenTimeout <= 0 {
		config.OpenTimeout = 30 * time.Second
	}
	if config.HalfOpenMaxCalls <= 0 {
		config.HalfOpenMaxCalls = 5
	}
	if config.ErrorThreshold <= 0 || config.ErrorThreshold >= 1 {
		config.ErrorThreshold = 0.5
	}

	cb := &CircuitBreaker{
		name:             config.Name,
		state:            Closed,
		window:           make([]windowBucket, config.WindowSize),
		windowSize:       config.WindowSize,
		bucketDuration:   config.BucketDuration,
		openTimeout:      config.OpenTimeout,
		halfOpenMaxCalls: config.HalfOpenMaxCalls,
		errorThreshold:   config.ErrorThreshold,
		lastStateChange:  time.Now(),
	}

	go cb.cleanupLoop()
	return cb
}

func (cb *CircuitBreaker) currentBucketIndex() int {
	return int(time.Now().Unix() % int64(cb.windowSize))
}

func (cb *CircuitBreaker) SetEventLogger(logger func(CircuitEvent)) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.eventLogger = logger
}

func (cb *CircuitBreaker) Name() string {
	return cb.name
}

func (cb *CircuitBreaker) State() State {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	return cb.state
}

func (cb *CircuitBreaker) Metrics() Metrics {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	return cb.metricsLocked()
}

func (cb *CircuitBreaker) metricsLocked() Metrics {
	currentIdx := cb.currentBucketIndex()

	var m Metrics
	for i, b := range cb.window {
		if i == currentIdx {
			continue
		}
		m.SuccessRequests += b.success
		m.FailureRequests += b.failure
		m.TimeoutRequests += b.timeout
	}
	m.TotalRequests = m.SuccessRequests + m.FailureRequests + m.TimeoutRequests
	return m
}

func (cb *CircuitBreaker) ErrorRate() float64 {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	m := cb.metricsLocked()
	if m.TotalRequests == 0 {
		return 0
	}
	return float64(m.FailureRequests+m.TimeoutRequests) / float64(m.TotalRequests)
}

func (cb *CircuitBreaker) errorRateLocked() float64 {
	m := cb.metricsLocked()
	if m.TotalRequests == 0 {
		return 0
	}
	return float64(m.FailureRequests+m.TimeoutRequests) / float64(m.TotalRequests)
}

func (cb *CircuitBreaker) cleanupLoop() {
	ticker := time.NewTicker(cb.bucketDuration)
	defer ticker.Stop()

	for range ticker.C {
		cb.mu.Lock()
		cb.checkStateTransitionLocked()
		cb.mu.Unlock()
	}
}

func (cb *CircuitBreaker) checkStateTransitionLocked() {
	now := time.Now()

	switch cb.state {
	case Open:
		if now.Sub(cb.openTime) >= cb.openTimeout {
			cb.setStateLocked(HalfOpen, "Open timeout expired")
			cb.halfOpenCalls = 0
			cb.halfOpenSuccessCount = 0
		}
	case Closed:
		errorRate := cb.errorRateLocked()
		m := cb.metricsLocked()
		if m.TotalRequests >= 10 && errorRate >= cb.errorThreshold {
			cb.setStateLocked(Open, "Error rate exceeded threshold")
			cb.openTime = now
		}
	}
}

func (cb *CircuitBreaker) setStateLocked(newState State, reason string) {
	if cb.state == newState {
		return
	}

	oldState := cb.state
	cb.state = newState
	cb.lastStateChange = time.Now()

	if cb.eventLogger != nil {
		cb.eventLogger(CircuitEvent{
			Timestamp: time.Now(),
			Name:      cb.name,
			From:      oldState,
			To:        newState,
			Reason:    reason,
		})
	}
}

func (cb *CircuitBreaker) setState(newState State, reason string) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.setStateLocked(newState, reason)
}

func (cb *CircuitBreaker) Allow() bool {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	currentIdx := cb.currentBucketIndex()
	if cb.window[currentIdx].success > 0 || cb.window[currentIdx].failure > 0 || cb.window[currentIdx].timeout > 0 {
		cb.window[currentIdx] = windowBucket{}
	}

	cb.checkStateTransitionLocked()

	switch cb.state {
	case Open:
		return false
	case HalfOpen:
		if cb.halfOpenCalls >= cb.halfOpenMaxCalls {
			return false
		}
		cb.halfOpenCalls++
		return true
	default:
		return true
	}
}

func (cb *CircuitBreaker) RecordSuccess() {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	currentIdx := cb.currentBucketIndex()
	cb.window[currentIdx].success++

	if cb.state == HalfOpen {
		cb.halfOpenSuccessCount++
		if cb.halfOpenSuccessCount >= halfOpenSuccessThreshold {
			cb.setStateLocked(Closed, "Recovery successful: 3 consecutive successes in HalfOpen state")
		}
	} else {
		cb.checkStateTransitionLocked()
	}
}

func (cb *CircuitBreaker) RecordFailure() {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	currentIdx := cb.currentBucketIndex()
	cb.window[currentIdx].failure++

	if cb.state == HalfOpen {
		cb.halfOpenSuccessCount = 0
		cb.setStateLocked(Open, "Recovery failed: failure in HalfOpen state")
		cb.openTime = time.Now()
	} else {
		cb.checkStateTransitionLocked()
	}
}

func (cb *CircuitBreaker) RecordTimeout() {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	currentIdx := cb.currentBucketIndex()
	cb.window[currentIdx].timeout++

	if cb.state == HalfOpen {
		cb.halfOpenSuccessCount = 0
		cb.setStateLocked(Open, "Recovery failed: timeout in HalfOpen state")
		cb.openTime = time.Now()
	} else {
		cb.checkStateTransitionLocked()
	}
}

func (cb *CircuitBreaker) ForceSetState(newState State) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.setStateLocked(newState, "Manually forced")
	if newState == Open {
		cb.openTime = time.Now()
	} else if newState == HalfOpen {
		cb.halfOpenCalls = 0
		cb.halfOpenSuccessCount = 0
	} else if newState == Closed {
		cb.halfOpenSuccessCount = 0
	}
}

func (cb *CircuitBreaker) Reset() {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.state = Closed
	cb.window = make([]windowBucket, cb.windowSize)
	cb.halfOpenCalls = 0
	cb.halfOpenSuccessCount = 0
	cb.lastStateChange = time.Now()
}
