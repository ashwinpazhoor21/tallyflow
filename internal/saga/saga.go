// Package saga is the sample workload: a payment saga that authorizes and
// captures a card payment with the provider, posts it to the ledger, waits a
// settlement delay, and pays the merchant out. When a later step is declined
// it runs compensations for the earlier ones.
//
//	authorize ──declined──────────────────────────────────▶ declined
//	capture   ──declined──▶ void_authorization ───────────▶ compensated
//	post_ledger ─insufficient funds─▶ refund_capture ─────▶ compensated
//	(timer: settlement)
//	payout    ──declined──▶ reverse_payment, refund_capture ▶ compensated
//	post_payout ──────────────────────────────────────────▶ settled
package saga

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"tallyflow/internal/engine"
	"tallyflow/internal/ledger"
	"tallyflow/internal/provider"
)

// Type is the registered workflow type name.
const Type = "payment"

// System accounts.
const (
	FeesAccount    = "platform:fees"
	PayoutsAccount = "external:payouts" // money that has left to merchants' banks
	FundingAccount = "external:funding" // where customer balances came from
)

// Payment is the workflow input. The workflow id is the payment id.
type Payment struct {
	Customer      string `json:"customer"`
	Merchant      string `json:"merchant"`
	Amount        int64  `json:"amount"` // cents
	Fee           int64  `json:"fee"`
	DeclineAt     string `json:"decline_at,omitempty"` // "", "authorize", "capture" or "payout"
	SettleDelayMS int64  `json:"settle_delay_ms"`
}

// Outcome is the workflow result.
type Outcome struct {
	Status string `json:"status"` // settled, declined or compensated
	Reason string `json:"reason,omitempty"`
}

// Step names. Effects are keyed by workflow id + step name, and the checker
// maps every effect back to the step that should have produced it.
const (
	StepAuthorize  = "authorize"
	StepCapture    = "capture"
	StepPostLedger = "post_ledger"
	StepPayout     = "payout"
	StepPostPayout = "post_payout"
	StepVoid       = "void_authorization"
	StepRefund     = "refund_capture"
	StepReverse    = "reverse_payment"
	TimerSettle    = "settlement"
)

// Transfer kinds written to the ledger, by the step that writes them.
var TransferKindStep = map[string]string{
	"payment":  StepPostLedger,
	"payout":   StepPostPayout,
	"reversal": StepReverse,
}

// Provider ops, by the step that performs them.
var ProviderOpStep = map[string]string{
	"authorize": StepAuthorize,
	"capture":   StepCapture,
	"void":      StepVoid,
	"refund":    StepRefund,
	"payout":    StepPayout,
}

// longRetry is used for every provider call and for compensations. A
// transient provider error is ambiguous (the call may have been applied and
// only the response lost), so giving up early and compensating could undo
// something that did happen; instead the same idempotency key is retried
// until the provider gives a definite answer. Compensations must eventually
// succeed for the same reason.
var longRetry = engine.RetryPolicy{MaxAttempts: 50, Base: 50 * time.Millisecond, Max: 2 * time.Second}

// Deps are the side-effect handles the activities use.
type Deps struct {
	Provider *provider.Provider
	Ledger   *ledger.Ledger
}

// Register adds the payment workflow to r.
func Register(r *engine.Registry, d Deps) {
	engine.Register(r, Type, d.workflow)
}

func (d Deps) providerStep(c *engine.Context, step, op string, p Payment, decline bool) (provider.Result, error) {
	return engine.Step(c, step, func(a engine.Activity) (provider.Result, error) {
		return d.Provider.Call(a, a.WorkflowID, op, p.Amount, decline)
	}, longRetry)
}

func (d Deps) ledgerStep(c *engine.Context, step, kind string, legs []ledger.Leg, policy ...engine.RetryPolicy) (int64, error) {
	return engine.Step(c, step, func(a engine.Activity) (int64, error) {
		if err := provider.LogCall(a, d.Ledger.Pool, a); err != nil {
			return 0, err
		}
		id, err := d.Ledger.Transfer(a, a.IdempotencyKey, a.WorkflowID, kind, legs)
		if errors.Is(err, ledger.ErrInsufficientFunds) || errors.Is(err, ledger.ErrUnbalanced) || errors.Is(err, ledger.ErrUnknownAccount) {
			return 0, engine.Permanent(err)
		}
		return id, err
	}, policy...)
}

// workflow is deterministic: it branches only on step results, which come
// from history on replay.
func (d Deps) workflow(c *engine.Context, p Payment) (Outcome, error) {
	auth, err := d.providerStep(c, StepAuthorize, "authorize", p, p.DeclineAt == "authorize")
	if err != nil {
		return Outcome{}, err
	}
	if auth.Status == "declined" {
		return Outcome{Status: "declined", Reason: "authorization declined"}, nil
	}

	capt, err := d.providerStep(c, StepCapture, "capture", p, p.DeclineAt == "capture")
	if err != nil || capt.Status == "declined" {
		if _, cerr := d.providerStep(c, StepVoid, "void", p, false); cerr != nil {
			return Outcome{}, fmt.Errorf("void after failed capture: %w", cerr)
		}
		return Outcome{Status: "compensated", Reason: "capture declined"}, nil
	}

	payment := []ledger.Leg{
		{Account: p.Customer, Amount: -p.Amount},
		{Account: p.Merchant, Amount: p.Amount - p.Fee},
		{Account: FeesAccount, Amount: p.Fee},
	}
	if _, err := d.ledgerStep(c, StepPostLedger, "payment", payment); err != nil {
		if _, cerr := d.providerStep(c, StepRefund, "refund", p, false); cerr != nil {
			return Outcome{}, fmt.Errorf("refund after failed posting: %w", cerr)
		}
		return Outcome{Status: "compensated", Reason: err.Error()}, nil
	}

	c.Sleep(TimerSettle, time.Duration(p.SettleDelayMS)*time.Millisecond)

	pay, err := d.providerStep(c, StepPayout, "payout", p, p.DeclineAt == "payout")
	if err != nil || pay.Status == "declined" {
		reverse := []ledger.Leg{
			{Account: p.Customer, Amount: p.Amount},
			{Account: p.Merchant, Amount: -(p.Amount - p.Fee)},
			{Account: FeesAccount, Amount: -p.Fee},
		}
		if _, cerr := d.ledgerStep(c, StepReverse, "reversal", reverse, longRetry); cerr != nil {
			return Outcome{}, fmt.Errorf("reverse after failed payout: %w", cerr)
		}
		if _, cerr := d.providerStep(c, StepRefund, "refund", p, false); cerr != nil {
			return Outcome{}, fmt.Errorf("refund after failed payout: %w", cerr)
		}
		return Outcome{Status: "compensated", Reason: "payout declined"}, nil
	}

	out := []ledger.Leg{
		{Account: p.Merchant, Amount: -(p.Amount - p.Fee)},
		{Account: PayoutsAccount, Amount: p.Amount - p.Fee},
	}
	if _, err := d.ledgerStep(c, StepPostPayout, "payout", out, longRetry); err != nil {
		return Outcome{}, fmt.Errorf("post payout: %w", err)
	}
	return Outcome{Status: "settled"}, nil
}

// Workload is a generated set of accounts and payments.
type Workload struct {
	Customers map[string]int64 // starting balance
	Merchants []string
	Payments  map[string]Payment // by workflow id
	Order     []string           // submission order
}

// Generate builds a reproducible workload from seed. Customer balances are
// set so some payments fail with insufficient funds; declineRate is the
// chance each payment is declined at one of the provider steps.
func Generate(seed uint64, prefix string, n, customers, merchants int, declineRate float64, settleDelay time.Duration) Workload {
	r := rand.New(rand.NewPCG(seed, 0x7a11f10))
	w := Workload{Customers: map[string]int64{}, Payments: map[string]Payment{}}
	for i := range customers {
		w.Customers[fmt.Sprintf("customer:%s-%d", prefix, i)] = int64(5_000 + r.IntN(20_000))
	}
	for i := range merchants {
		w.Merchants = append(w.Merchants, fmt.Sprintf("merchant:%s-%d", prefix, i))
	}
	stages := []string{"authorize", "capture", "payout"}
	for i := range n {
		amount := int64(500 + r.IntN(4_500))
		p := Payment{
			Customer:      fmt.Sprintf("customer:%s-%d", prefix, r.IntN(customers)),
			Merchant:      w.Merchants[r.IntN(merchants)],
			Amount:        amount,
			Fee:           amount * 3 / 100,
			SettleDelayMS: settleDelay.Milliseconds(),
		}
		if r.Float64() < declineRate {
			p.DeclineAt = stages[r.IntN(len(stages))]
		}
		id := fmt.Sprintf("pay-%s-%04d", prefix, i)
		w.Payments[id] = p
		w.Order = append(w.Order, id)
	}
	return w
}

// Setup creates the system accounts and funds the customers.
func Setup(ctx context.Context, l *ledger.Ledger, w Workload) error {
	for _, a := range []struct {
		id  string
		neg bool
	}{{FundingAccount, true}, {FeesAccount, false}, {PayoutsAccount, false}} {
		if err := l.CreateAccount(ctx, a.id, a.neg); err != nil {
			return err
		}
	}
	for _, m := range w.Merchants {
		if err := l.CreateAccount(ctx, m, false); err != nil {
			return err
		}
	}
	for c, bal := range w.Customers {
		if err := l.CreateAccount(ctx, c, false); err != nil {
			return err
		}
		if _, err := l.Transfer(ctx, "fund:"+c, "", "funding", []ledger.Leg{{Account: FundingAccount, Amount: -bal}, {Account: c, Amount: bal}}); err != nil {
			return err
		}
	}
	return nil
}
