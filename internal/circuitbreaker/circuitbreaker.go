package circuitbreaker

import (
	"context"
	"errors"
	"sync"
	"time"
)

var (
	ErrCircuitOpen = errors.New("circuit breaker is open")
)

type State int

const (
	StateClosed State = iota
	StateOpen
	StateHalfOpen
)

type CircuitBreaker struct {
	maxFailures     int
	resetTimeout    time.Duration
	halfOpenMaxOps  int
	halfOpenSuccess int

	mu           sync.RWMutex
	state        State
	failures     int
	lastFailTime time.Time
	halfOpenOps  int
	halfOpenSucc int
}

type Config struct {
	MaxFailures     int
	ResetTimeout    time.Duration
	HalfOpenMaxOps  int
	HalfOpenSuccess int
}

func DefaultConfig() Config {
	return Config{
		MaxFailures:     5,
		ResetTimeout:    60 * time.Second,
		HalfOpenMaxOps:  3,
		HalfOpenSuccess: 2,
	}
}

func New(config Config) *CircuitBreaker {
	return &CircuitBreaker{
		maxFailures:     config.MaxFailures,
		resetTimeout:    config.ResetTimeout,
		halfOpenMaxOps:  config.HalfOpenMaxOps,
		halfOpenSuccess: config.HalfOpenSuccess,
		state:           StateClosed,
	}
}

func (cb *CircuitBreaker) Execute(ctx context.Context, fn func() error) error {
	if err := cb.beforeCall(); err != nil {
		return err
	}

	err := fn()
	cb.afterCall(err)
	return err
}

func (cb *CircuitBreaker) beforeCall() error {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	switch cb.state {
	case StateClosed:
		return nil
	case StateOpen:
		if time.Since(cb.lastFailTime) >= cb.resetTimeout {
			cb.state = StateHalfOpen
			cb.halfOpenOps = 0
			cb.halfOpenSucc = 0
			return nil
		}
		return ErrCircuitOpen
	case StateHalfOpen:
		if cb.halfOpenOps >= cb.halfOpenMaxOps {
			return ErrCircuitOpen
		}
		return nil
	}
	return nil
}

func (cb *CircuitBreaker) afterCall(err error) {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	if err != nil {
		cb.onFailure()
	} else {
		cb.onSuccess()
	}
}

func (cb *CircuitBreaker) onFailure() {
	switch cb.state {
	case StateClosed:
		cb.failures++
		if cb.failures >= cb.maxFailures {
			cb.state = StateOpen
			cb.lastFailTime = time.Now()
		}
	case StateHalfOpen:
		cb.state = StateOpen
		cb.lastFailTime = time.Now()
		cb.failures = cb.maxFailures
		cb.halfOpenOps = 0
		cb.halfOpenSucc = 0
	case StateOpen:
		cb.lastFailTime = time.Now()
	}
}

func (cb *CircuitBreaker) onSuccess() {
	switch cb.state {
	case StateClosed:
		cb.failures = 0
	case StateHalfOpen:
		cb.halfOpenOps++
		cb.halfOpenSucc++
		if cb.halfOpenSucc >= cb.halfOpenSuccess {
			cb.state = StateClosed
			cb.failures = 0
			cb.halfOpenOps = 0
			cb.halfOpenSucc = 0
		}
	}
}

func (cb *CircuitBreaker) State() State {
	cb.mu.RLock()
	defer cb.mu.RUnlock()
	return cb.state
}

func (cb *CircuitBreaker) Reset() {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.state = StateClosed
	cb.failures = 0
	cb.halfOpenOps = 0
	cb.halfOpenSucc = 0
}
