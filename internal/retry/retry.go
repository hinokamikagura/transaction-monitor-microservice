package retry

import (
	"context"
	"errors"
	"fmt"
	"time"

	"blockchain-monitor/internal/circuitbreaker"
	"blockchain-monitor/internal/utils"
)

type Retrier struct {
	config         utils.RetryConfig
	circuitBreaker *circuitbreaker.CircuitBreaker
}

func NewRetrier(config utils.RetryConfig) *Retrier {
	return &Retrier{
		config: config,
	}
}

func (r *Retrier) WithCircuitBreaker(cb *circuitbreaker.CircuitBreaker) *Retrier {
	r.circuitBreaker = cb
	return r
}

func (r *Retrier) Do(ctx context.Context, fn func() error) error {
	if r.circuitBreaker != nil {
		return r.circuitBreaker.Execute(ctx, func() error {
			return utils.RetryWithContext(ctx, r.config, fn)
		})
	}
	return utils.RetryWithContext(ctx, r.config, fn)
}

func (r *Retrier) DoWithBackoff(ctx context.Context, fn func() error) error {
	var lastErr error
	delay := r.config.InitialDelay

	for attempt := 1; attempt <= r.config.MaxAttempts; attempt++ {
		select {
		case <-ctx.Done():
			return fmt.Errorf("context cancelled: %w", ctx.Err())
		default:
		}

		if r.circuitBreaker != nil {
			err := r.circuitBreaker.Execute(ctx, fn)
			if err == nil {
				return nil
			}
			if errors.Is(err, circuitbreaker.ErrCircuitOpen) {
				return err
			}
			lastErr = err
		} else {
			if err := fn(); err != nil {
				lastErr = err
			} else {
				return nil
			}
		}

		if attempt == r.config.MaxAttempts {
			break
		}

		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return fmt.Errorf("context cancelled: %w", ctx.Err())
		case <-timer.C:
		}

		delay = time.Duration(float64(delay) * r.config.Multiplier)
		if delay > r.config.MaxDelay {
			delay = r.config.MaxDelay
		}
	}

	return fmt.Errorf("failed after %d attempts: %w", r.config.MaxAttempts, lastErr)
}
