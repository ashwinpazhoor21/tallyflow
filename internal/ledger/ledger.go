// Package ledger is a double-entry ledger on Postgres.
//
// A transfer is a set of legs (account, signed amount in cents) that sum to
// zero. Each transfer runs in a SERIALIZABLE transaction: it looks up its
// idempotency key, reads the balances it will change, checks that no
// ordinary account goes negative, then writes the entries and the new
// balances. All of those are read-then-write steps; under SERIALIZABLE
// Postgres aborts (SQLSTATE 40001) any transaction whose reads were
// invalidated by a concurrent commit, and Transfer retries it.
package ledger

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Leg is one side of a transfer: negative debits the account, positive
// credits it.
type Leg struct {
	Account string `json:"account"`
	Amount  int64  `json:"amount"`
}

var (
	ErrInsufficientFunds = errors.New("insufficient funds")
	ErrUnbalanced        = errors.New("legs do not sum to zero")
	ErrUnknownAccount    = errors.New("unknown account")
	ErrTooManyRetries    = errors.New("serialization retries exhausted")
)

// Ledger posts transfers.
type Ledger struct {
	Pool       *pgxpool.Pool
	MaxRetries int // serialization-failure retries per transfer; default 30

	// Retries counts serialization/deadlock retries, for measurement.
	Retries atomic.Int64
	// OnRetry, if set, is called on every retry (the worker logs it so the
	// benchmark can count retries across processes that get killed).
	OnRetry func(err error)
}

// CreateAccount adds an account. allowNegative is for system accounts that
// stand for money outside the ledger (a funding source, a payout sink).
func (l *Ledger) CreateAccount(ctx context.Context, id string, allowNegative bool) error {
	_, err := l.Pool.Exec(ctx, `INSERT INTO accounts (id, allow_negative) VALUES ($1, $2) ON CONFLICT (id) DO NOTHING`, id, allowNegative)
	return err
}

// Balance returns an account's balance.
func (l *Ledger) Balance(ctx context.Context, id string) (int64, error) {
	var b int64
	err := l.Pool.QueryRow(ctx, `SELECT balance FROM accounts WHERE id = $1`, id).Scan(&b)
	return b, err
}

func validate(legs []Leg) error {
	if len(legs) < 2 {
		return fmt.Errorf("%w: need at least two legs", ErrUnbalanced)
	}
	var sum int64
	for _, l := range legs {
		if l.Amount == 0 {
			return fmt.Errorf("%w: zero leg on %s", ErrUnbalanced, l.Account)
		}
		sum += l.Amount
	}
	if sum != 0 {
		return fmt.Errorf("%w: sum %d", ErrUnbalanced, sum)
	}
	return nil
}

// Retryable reports whether err is a serialization failure or deadlock,
// which mean "run the whole transaction again".
func Retryable(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && (pgErr.Code == "40001" || pgErr.Code == "40P01")
}

// duplicateKey is a concurrent transfer with the same idempotency key
// committing first; running again finds it and returns its id.
func duplicateKey(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == "transfers_idempotency_key_key"
}

// Transfer posts legs once per idempotency key. Posting the same key again
// returns the original transfer id and changes nothing.
func (l *Ledger) Transfer(ctx context.Context, key, workflowID, kind string, legs []Leg) (int64, error) {
	if err := validate(legs); err != nil {
		return 0, err
	}
	max := l.MaxRetries
	if max <= 0 {
		max = 30
	}
	for attempt := 0; ; attempt++ {
		var id int64
		err := pgx.BeginTxFunc(ctx, l.Pool, pgx.TxOptions{IsoLevel: pgx.Serializable}, func(tx pgx.Tx) error {
			var err error
			id, err = TransferTx(ctx, tx, key, workflowID, kind, legs)
			return err
		})
		if err == nil || !(Retryable(err) || duplicateKey(err)) {
			return id, err
		}
		l.Retries.Add(1)
		if l.OnRetry != nil {
			l.OnRetry(err)
		}
		if attempt >= max {
			return 0, fmt.Errorf("%w: %v", ErrTooManyRetries, err)
		}
		// Short randomized pause so conflicting transactions spread out.
		backoff := time.Duration(1+rand.IntN(1<<min(attempt, 6))) * time.Millisecond
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
}

// Balances reads the current balance and allow_negative flag of accounts.
func Balances(ctx context.Context, tx pgx.Tx, ids []string) (map[string]int64, map[string]bool, error) {
	rows, err := tx.Query(ctx, `SELECT id, balance, allow_negative FROM accounts WHERE id = ANY($1)`, ids)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	bal, neg := map[string]int64{}, map[string]bool{}
	for rows.Next() {
		var id string
		var b int64
		var n bool
		if err := rows.Scan(&id, &b, &n); err != nil {
			return nil, nil, err
		}
		bal[id], neg[id] = b, n
	}
	return bal, neg, rows.Err()
}

// TransferTx is the body of a transfer. It is correct only when tx is
// SERIALIZABLE: it checks balances it read earlier in the same transaction.
// It is exported so tests can run it under weaker isolation and show what
// breaks.
func TransferTx(ctx context.Context, tx pgx.Tx, key, workflowID, kind string, legs []Leg) (int64, error) {
	var id int64
	err := tx.QueryRow(ctx, `SELECT id FROM transfers WHERE idempotency_key = $1`, key).Scan(&id)
	if err == nil {
		return id, nil // already posted
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return 0, err
	}
	ids := make([]string, 0, len(legs))
	for _, l := range legs {
		ids = append(ids, l.Account)
	}
	bal, neg, err := Balances(ctx, tx, ids)
	if err != nil {
		return 0, err
	}
	next := map[string]int64{}
	for _, l := range legs {
		if _, ok := bal[l.Account]; !ok {
			return 0, fmt.Errorf("%w: %s", ErrUnknownAccount, l.Account)
		}
		if _, seen := next[l.Account]; !seen {
			next[l.Account] = bal[l.Account]
		}
		next[l.Account] += l.Amount
	}
	for acct, b := range next {
		if b < 0 && !neg[acct] {
			return 0, fmt.Errorf("%w: %s would be %d", ErrInsufficientFunds, acct, b)
		}
	}
	return WriteTransfer(ctx, tx, key, workflowID, kind, legs)
}

// WriteTransfer inserts the transfer and its entries and applies the legs to
// the balances. Accounts are updated in sorted order so two transfers
// touching the same accounts lock them in the same order.
func WriteTransfer(ctx context.Context, tx pgx.Tx, key, workflowID, kind string, legs []Leg) (int64, error) {
	var id int64
	if err := tx.QueryRow(ctx, `INSERT INTO transfers (idempotency_key, workflow_id, kind) VALUES ($1, $2, $3) RETURNING id`,
		key, workflowID, kind).Scan(&id); err != nil {
		return 0, err
	}
	sorted := slices.Clone(legs)
	slices.SortFunc(sorted, func(a, b Leg) int {
		if a.Account < b.Account {
			return -1
		}
		if a.Account > b.Account {
			return 1
		}
		return 0
	})
	for _, l := range sorted {
		if _, err := tx.Exec(ctx, `INSERT INTO entries (transfer_id, account_id, amount) VALUES ($1, $2, $3)`, id, l.Account, l.Amount); err != nil {
			return 0, err
		}
		if _, err := tx.Exec(ctx, `UPDATE accounts SET balance = balance + $2 WHERE id = $1`, l.Account, l.Amount); err != nil {
			return 0, err
		}
	}
	return id, nil
}
