package checker

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"tallyflow/internal/engine"
	"tallyflow/internal/ledger"
	"tallyflow/internal/provider"
	"tallyflow/internal/saga"
	"tallyflow/internal/testdb"
)

func TestMain(m *testing.M) { testdb.Main(m) }

// runSaga runs a small workload in process (no faults) and returns the pool
// and the submitted ids. Payments cover every saga path.
func runSaga(t *testing.T) (*pgxpool.Pool, []string) {
	t.Helper()
	ctx := context.Background()
	pool := testdb.Pool(t)
	w := saga.Generate(1, "c", 40, 4, 2, 0.4, 20*time.Millisecond)
	deps := saga.Deps{Provider: &provider.Provider{Pool: pool}, Ledger: &ledger.Ledger{Pool: pool}}
	if err := saga.Setup(ctx, deps.Ledger, w); err != nil {
		t.Fatal(err)
	}
	reg := engine.NewRegistry()
	saga.Register(reg, deps)
	store := &engine.Store{Pool: pool}
	for _, id := range w.Order {
		if _, err := store.Submit(ctx, id, saga.Type, w.Payments[id]); err != nil {
			t.Fatal(err)
		}
	}
	wctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		(&engine.Worker{Store: store, Registry: reg, ID: "w", Concurrency: 16, Poll: 5 * time.Millisecond,
			Log: slog.New(slog.NewTextHandler(io.Discard, nil))}).Run(wctx)
		close(done)
	}()
	deadline := time.Now().Add(30 * time.Second)
	for {
		var n int
		pool.QueryRow(ctx, `SELECT count(*) FROM workflows WHERE status <> 'running'`).Scan(&n)
		if n == len(w.Order) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("workload did not finish")
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done
	return pool, w.Order
}

func TestCleanRunPassesAndCoversEverySagaPath(t *testing.T) {
	pool, ids := runSaga(t)
	r, err := Check(context.Background(), pool, ids)
	if err != nil {
		t.Fatal(err)
	}
	if !r.OK() {
		t.Fatalf("clean run reported problems: %+v", r)
	}
	for _, o := range []string{"settled", "declined", "compensated"} {
		if r.Outcomes[o] == 0 {
			t.Fatalf("no %s payments in the workload: %v", o, r.Outcomes)
		}
	}
	t.Logf("outcomes %v", r.Outcomes)
}

// Each corruption below is something a buggy engine could do; the checker
// must notice every one.
func TestCheckerDetectsEachKindOfProblem(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name  string
		sql   string
		field func(Report) int
	}{
		{"step recorded twice", `INSERT INTO history (workflow_id, seq, kind, name)
			SELECT workflow_id, 1000, kind, name FROM history WHERE kind = 'StepCompleted' AND name = 'authorize' LIMIT 1`,
			func(r Report) int { return r.DuplicateStepEvents }},
		{"capture applied twice", `INSERT INTO provider_ops (idempotency_key, payment_id, op, amount, status)
			SELECT idempotency_key || '/again', payment_id, op, amount, status FROM provider_ops WHERE op = 'capture' LIMIT 1`,
			func(r Report) int { return r.DuplicateEffects }},
		{"workflow lost", `UPDATE workflows SET status = 'running' WHERE id = (SELECT min(id) FROM workflows)`,
			func(r Report) int { return r.Lost }},
		{"effect without a recorded step", `DELETE FROM history WHERE kind = 'StepCompleted' AND name = 'refund_capture'
			AND workflow_id = (SELECT min(workflow_id) FROM history WHERE name = 'refund_capture')`,
			func(r Report) int { return r.OrphanEffects }},
		{"step recorded but effect missing", `DELETE FROM provider_ops WHERE idempotency_key = (SELECT min(idempotency_key) FROM provider_ops WHERE op = 'authorize')`,
			func(r Report) int { return r.MissingEffects }},
		{"ledger posting changed", `UPDATE entries SET amount = amount + 1 WHERE id = (SELECT max(id) FROM entries)`,
			func(r Report) int { return r.LedgerViolations }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pool, ids := runSaga(t)
			if _, err := pool.Exec(ctx, tc.sql); err != nil {
				t.Fatal(err)
			}
			r, err := Check(ctx, pool, ids)
			if err != nil {
				t.Fatal(err)
			}
			if tc.field(r) == 0 || r.OK() {
				t.Fatalf("not detected: %+v", r)
			}
		})
	}
}
