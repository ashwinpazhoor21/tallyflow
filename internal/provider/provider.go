// Package provider simulates an external payment provider (a card network
// or a bank API). It behaves like a well-behaved real one: it dedupes calls
// by idempotency key and returns the original answer for a repeated key. It
// also misbehaves on purpose: it adds latency, fails some calls before
// applying them, and applies some calls but then "loses the response" by
// returning an error, which is the case idempotency keys exist for.
//
// It stores its state in the same Postgres database as the engine only for
// convenience; the engine never writes provider tables in the same
// transaction as its own, so it is as external as a remote API would be.
package provider

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"tallyflow/internal/engine"
)

// Result is the provider's answer.
type Result struct {
	Status string `json:"status"` // "ok" or "declined"
}

// ErrTransient is a simulated network or 5xx error: retry with the same key.
var ErrTransient = errors.New("provider: transient error")

// Provider is the simulated payment provider.
type Provider struct {
	Pool       *pgxpool.Pool
	FailBefore float64       // probability a call fails before it is applied
	FailAfter  float64       // probability a call is applied but its response is lost
	MinLatency time.Duration // simulated network and processing time
	MaxLatency time.Duration

	mu  sync.Mutex
	rng *rand.Rand
}

func (p *Provider) roll() (before, after bool, latency time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.rng == nil {
		p.rng = rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))
	}
	latency = p.MinLatency
	if p.MaxLatency > p.MinLatency {
		latency += time.Duration(p.rng.Int64N(int64(p.MaxLatency - p.MinLatency)))
	}
	return p.rng.Float64() < p.FailBefore, p.rng.Float64() < p.FailAfter, latency
}

// LogCall records that a side-effect call was made (for measurement only).
func LogCall(ctx context.Context, pool *pgxpool.Pool, a engine.Activity) error {
	_, err := pool.Exec(ctx, `INSERT INTO effect_calls (idempotency_key, worker_id, fencing_token) VALUES ($1, $2, $3)`,
		a.IdempotencyKey, a.WorkerID, a.FencingToken)
	return err
}

// Call performs op (authorize, capture, void, refund, payout) for a payment.
// decline makes the provider answer "declined" (a business outcome, not an
// error). The answer for a given idempotency key never changes.
func (p *Provider) Call(a engine.Activity, paymentID, op string, amount int64, decline bool) (Result, error) {
	if err := LogCall(a, p.Pool, a); err != nil {
		return Result{}, err
	}
	failBefore, failAfter, latency := p.roll()
	select {
	case <-time.After(latency):
	case <-a.Done():
		return Result{}, a.Err()
	}
	if failBefore {
		return Result{}, ErrTransient
	}
	status := "ok"
	if decline {
		status = "declined"
	}
	var stored string
	err := p.Pool.QueryRow(a, `
		WITH ins AS (
			INSERT INTO provider_ops (idempotency_key, payment_id, op, amount, status)
			VALUES ($1, $2, $3, $4, $5)
			ON CONFLICT (idempotency_key) DO NOTHING
			RETURNING status
		)
		SELECT status FROM ins
		UNION ALL
		SELECT status FROM provider_ops WHERE idempotency_key = $1
		LIMIT 1`, a.IdempotencyKey, paymentID, op, amount, status).Scan(&stored)
	if err != nil {
		return Result{}, err
	}
	if failAfter {
		return Result{}, ErrTransient // applied, but the caller never hears back
	}
	return Result{Status: stored}, nil
}
