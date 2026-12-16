// Package checker reads everything a run left behind (workflows, histories,
// provider operations, ledger) and reports what went wrong. It trusts none
// of the engine's own bookkeeping: duplicates are counted from the effects
// themselves, not from the idempotency tables that are meant to prevent them.
package checker

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"tallyflow/internal/ledger"
	"tallyflow/internal/saga"
)

// Report is the checker's verdict on one database.
type Report struct {
	Workflows int            `json:"workflows"`
	ByStatus  map[string]int `json:"by_status"` // running, completed, failed, blocked
	Outcomes  map[string]int `json:"outcomes"`  // settled, declined, compensated (completed only)
	Missing   int            `json:"missing"`   // submitted ids with no workflow row
	Lost      int            `json:"lost"`      // missing, or never reached completed/failed
	Failed    int            `json:"failed"`    // ended in WorkflowFailed (needs an operator)

	// Duplicate step executions, counted two independent ways.
	DuplicateStepEvents int `json:"duplicate_step_events"` // a step completed (or failed) more than once in history
	DuplicateEffects    int `json:"duplicate_effects"`     // a provider op or ledger posting applied more than once for one payment

	OrphanEffects   int `json:"orphan_effects"`   // effect applied but its step never recorded (finished workflows)
	MissingEffects  int `json:"missing_effects"`  // step recorded as done but its effect is absent
	HistoryErrors   int `json:"history_errors"`   // gaps, bad first event, events after the end, early timers
	MoneyMismatches int `json:"money_mismatches"` // a payment's net ledger effect disagrees with its outcome

	Ledger           ledger.Report `json:"ledger"`
	LedgerViolations int           `json:"ledger_violations"`

	// Evidence that faults actually bit (informational, not failures).
	ReexecutedSteps int `json:"reexecuted_steps"` // side-effect keys called more than once
	ExtraCalls      int `json:"extra_calls"`      // total calls beyond the first per key
	Claims          int `json:"claims"`           // total task claims

	Details []string `json:"details,omitempty"` // first problems found, for debugging
}

// DuplicateSteps is the headline metric: step executions whose effect or
// completion was recorded more than once.
func (r Report) DuplicateSteps() int { return r.DuplicateStepEvents + r.DuplicateEffects }

// OK reports whether the run is clean.
func (r Report) OK() bool {
	return r.Lost == 0 && r.Failed == 0 && r.DuplicateSteps() == 0 && r.OrphanEffects == 0 &&
		r.MissingEffects == 0 && r.HistoryErrors == 0 && r.MoneyMismatches == 0 && r.LedgerViolations == 0
}

func (r *Report) detail(format string, args ...any) {
	if len(r.Details) < 50 {
		r.Details = append(r.Details, fmt.Sprintf(format, args...))
	}
}

type queryer interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// each runs sql and calls fn per row with the scanned values.
func each(ctx context.Context, q queryer, sql string, fn func(vals []any)) error {
	rows, err := q.Query(ctx, sql)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		vals, err := rows.Values()
		if err != nil {
			return err
		}
		fn(vals)
	}
	return rows.Err()
}

func toInt(v any) int {
	switch n := v.(type) {
	case int64:
		return int(n)
	case int32:
		return int(n)
	case int:
		return n
	}
	return 0
}

// Check inspects the database. expected lists the workflow ids that were
// submitted (nil to skip the missing-workflow check).
func Check(ctx context.Context, pool *pgxpool.Pool, expected []string) (Report, error) {
	r := Report{ByStatus: map[string]int{}, Outcomes: map[string]int{}}
	err := pgx.BeginTxFunc(ctx, pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		return check(ctx, tx, expected, &r)
	})
	if err != nil {
		return r, err
	}
	r.Ledger, err = ledger.Check(ctx, pool)
	r.LedgerViolations = len(r.Ledger.Violations)
	for _, v := range r.Ledger.Violations {
		r.detail("ledger: %s", v)
	}
	return r, err
}

type wfInfo struct {
	status  string
	outcome string
	payment saga.Payment
}

func check(ctx context.Context, tx pgx.Tx, expected []string, r *Report) error {
	// Workflows and their status.
	wfs := map[string]*wfInfo{}
	rows, err := tx.Query(ctx, `SELECT id, status, input, coalesce(result->>'status', '') FROM workflows`)
	if err != nil {
		return err
	}
	for rows.Next() {
		var id, status, outcome string
		var input []byte
		if err := rows.Scan(&id, &status, &input, &outcome); err != nil {
			rows.Close()
			return err
		}
		w := &wfInfo{status: status, outcome: outcome}
		_ = json.Unmarshal(input, &w.payment)
		wfs[id] = w
		r.ByStatus[status]++
		if status == "completed" {
			r.Outcomes[outcome]++
		}
		switch status {
		case "completed":
		case "failed":
			r.Failed++
			r.detail("workflow %s failed", id)
		default:
			r.Lost++
			r.detail("workflow %s never finished: status %s", id, status)
		}
	}
	rows.Close()
	r.Workflows = len(wfs)
	for _, id := range expected {
		if _, ok := wfs[id]; !ok {
			r.Missing++
			r.Lost++
			r.detail("workflow %s was submitted but does not exist", id)
		}
	}

	// History integrity.
	historyChecks := []struct{ name, sql string }{
		{"gap or bad numbering", `SELECT workflow_id, count(*) FROM history GROUP BY workflow_id HAVING min(seq) <> 1 OR max(seq) <> count(*)`},
		{"first event is not WorkflowStarted", `SELECT workflow_id, 1 FROM history WHERE seq = 1 AND kind <> 'WorkflowStarted'`},
		{"more than one terminal event", `SELECT workflow_id, count(*) FROM history WHERE kind IN ('WorkflowCompleted','WorkflowFailed') GROUP BY workflow_id HAVING count(*) > 1`},
		{"events after the terminal event", `SELECT h.workflow_id, count(*) FROM history h JOIN history t ON t.workflow_id = h.workflow_id
			AND t.kind IN ('WorkflowCompleted','WorkflowFailed') AND h.seq > t.seq GROUP BY h.workflow_id`},
		{"finished status without terminal event", `SELECT w.id, 1 FROM workflows w WHERE w.status IN ('completed','failed')
			AND NOT EXISTS (SELECT 1 FROM history h WHERE h.workflow_id = w.id AND h.kind IN ('WorkflowCompleted','WorkflowFailed'))`},
		{"timer fired before its fire time", `SELECT f.workflow_id, 1 FROM history f JOIN history s ON s.workflow_id = f.workflow_id
			AND s.name = f.name AND s.kind = 'TimerStarted' AND f.kind = 'TimerFired'
			WHERE f.created_at < (s.payload->>'fire_at')::timestamptz`},
		{"timer started or fired twice", `SELECT workflow_id, count(*) FROM history WHERE kind IN ('TimerStarted','TimerFired')
			GROUP BY workflow_id, name, kind HAVING count(*) > 1`},
	}
	for _, hc := range historyChecks {
		if err := each(ctx, tx, hc.sql, func(v []any) {
			r.HistoryErrors++
			r.detail("history %v: %s", v[0], hc.name)
		}); err != nil {
			return fmt.Errorf("%s: %w", hc.name, err)
		}
	}

	// Duplicate step completions in history.
	if err := each(ctx, tx, `SELECT workflow_id, name, count(*) FROM history WHERE kind IN ('StepCompleted','StepFailed')
		GROUP BY workflow_id, name HAVING count(*) > 1`, func(v []any) {
		r.DuplicateStepEvents += toInt(v[2]) - 1
		r.detail("history %v: step %v recorded %v times", v[0], v[1], v[2])
	}); err != nil {
		return err
	}

	// Duplicate effects, counted per payment and operation from the effects
	// themselves, so a broken idempotency key cannot hide them.
	if err := each(ctx, tx, `SELECT payment_id, op, count(*) FROM provider_ops GROUP BY payment_id, op HAVING count(*) > 1`, func(v []any) {
		r.DuplicateEffects += toInt(v[2]) - 1
		r.detail("provider: %v %v applied %v times", v[0], v[1], v[2])
	}); err != nil {
		return err
	}
	if err := each(ctx, tx, `SELECT workflow_id, kind, count(*) FROM transfers WHERE workflow_id <> '' GROUP BY workflow_id, kind HAVING count(*) > 1`, func(v []any) {
		r.DuplicateEffects += toInt(v[2]) - 1
		r.detail("ledger: %v %v posted %v times", v[0], v[1], v[2])
	}); err != nil {
		return err
	}

	// Effects versus history, for finished workflows.
	completed := map[string]bool{} // workflow_id + "/" + step
	if err := each(ctx, tx, `SELECT workflow_id, name FROM history WHERE kind = 'StepCompleted'`, func(v []any) {
		completed[v[0].(string)+"/"+v[1].(string)] = true
	}); err != nil {
		return err
	}
	finished := func(id string) bool {
		w, ok := wfs[id]
		return ok && (w.status == "completed" || w.status == "failed")
	}
	effects := map[string]bool{}
	type eff struct{ wf, step, what string }
	var all []eff
	if err := each(ctx, tx, `SELECT payment_id, op FROM provider_ops`, func(v []any) {
		all = append(all, eff{v[0].(string), saga.ProviderOpStep[v[1].(string)], "provider " + v[1].(string)})
	}); err != nil {
		return err
	}
	if err := each(ctx, tx, `SELECT workflow_id, kind FROM transfers WHERE workflow_id <> ''`, func(v []any) {
		all = append(all, eff{v[0].(string), saga.TransferKindStep[v[1].(string)], "ledger " + v[1].(string)})
	}); err != nil {
		return err
	}
	for _, e := range all {
		effects[e.wf+"/"+e.step] = true
		if finished(e.wf) && !completed[e.wf+"/"+e.step] {
			r.OrphanEffects++
			r.detail("%s: %s applied but step %s never recorded", e.wf, e.what, e.step)
		}
	}
	effectSteps := map[string]bool{}
	for _, s := range saga.ProviderOpStep {
		effectSteps[s] = true
	}
	for _, s := range saga.TransferKindStep {
		effectSteps[s] = true
	}
	for key := range completed {
		step := key[strings.LastIndex(key, "/")+1:]
		if effectSteps[step] && !effects[key] {
			r.MissingEffects++
			r.detail("%s recorded as completed but its effect is absent", key)
		}
	}

	// Each payment's net effect on the ledger must match its outcome.
	net := map[string]map[string]int64{} // workflow -> account -> sum
	if err := each(ctx, tx, `SELECT t.workflow_id, e.account_id, sum(e.amount)::bigint FROM transfers t JOIN entries e ON e.transfer_id = t.id
		WHERE t.workflow_id <> '' GROUP BY t.workflow_id, e.account_id`, func(v []any) {
		wf, acct := v[0].(string), v[1].(string)
		if net[wf] == nil {
			net[wf] = map[string]int64{}
		}
		net[wf][acct] = v[2].(int64)
	}); err != nil {
		return err
	}
	for id, w := range wfs {
		if w.status != "completed" {
			continue
		}
		p := w.payment
		want := map[string]int64{}
		if w.outcome == "settled" {
			want[p.Customer] = -p.Amount
			want[saga.FeesAccount] = p.Fee
			want[saga.PayoutsAccount] = p.Amount - p.Fee
		}
		got := net[id]
		for acct, g := range got {
			if g != want[acct] {
				r.MoneyMismatches++
				r.detail("%s (%s): %s net %d, want %d", id, w.outcome, acct, g, want[acct])
			}
		}
		for acct, wv := range want {
			if _, ok := got[acct]; !ok && wv != 0 {
				r.MoneyMismatches++
				r.detail("%s (%s): %s untouched, want net %d", id, w.outcome, acct, wv)
			}
		}
	}

	// Evidence that faults happened.
	if err := tx.QueryRow(ctx, `SELECT count(*), coalesce(sum(n - 1), 0)::bigint FROM
		(SELECT count(*) AS n FROM effect_calls GROUP BY idempotency_key HAVING count(*) > 1) x`).Scan(&r.ReexecutedSteps, &r.ExtraCalls); err != nil {
		return err
	}
	return tx.QueryRow(ctx, `SELECT coalesce(sum(claims), 0)::bigint FROM tasks`).Scan(&r.Claims)
}
