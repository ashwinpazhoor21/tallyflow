package ledger

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"tallyflow/internal/testdb"
)

func TestMain(m *testing.M) { testdb.Main(m) }

func setup(t *testing.T, accounts map[string]int64) (*Ledger, *pgxpool.Pool) {
	t.Helper()
	pool := testdb.Pool(t)
	l := &Ledger{Pool: pool}
	ctx := context.Background()
	if err := l.CreateAccount(ctx, "external:funding", true); err != nil {
		t.Fatal(err)
	}
	for id, bal := range accounts {
		if err := l.CreateAccount(ctx, id, false); err != nil {
			t.Fatal(err)
		}
		if bal > 0 {
			if _, err := l.Transfer(ctx, "fund:"+id, "", "fund", []Leg{{"external:funding", -bal}, {id, bal}}); err != nil {
				t.Fatal(err)
			}
		}
	}
	return l, pool
}

func mustClean(t *testing.T, pool *pgxpool.Pool) Report {
	t.Helper()
	r, err := Check(context.Background(), pool)
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Violations) > 0 {
		t.Fatalf("invariant violations: %v", r.Violations)
	}
	return r
}

func TestTransferMovesMoneyAndIsIdempotent(t *testing.T) {
	l, pool := setup(t, map[string]int64{"alice": 1000, "bob": 0, "fees": 0})
	ctx := context.Background()
	legs := []Leg{{"alice", -500}, {"bob", 490}, {"fees", 10}}
	id1, err := l.Transfer(ctx, "pay-1", "wf", "payment", legs)
	if err != nil {
		t.Fatal(err)
	}
	id2, err := l.Transfer(ctx, "pay-1", "wf", "payment", legs) // a retry
	if err != nil || id2 != id1 {
		t.Fatalf("retry: id=%d err=%v, want original id %d", id2, err, id1)
	}
	for acct, want := range map[string]int64{"alice": 500, "bob": 490, "fees": 10} {
		if got, _ := l.Balance(ctx, acct); got != want {
			t.Fatalf("%s = %d, want %d", acct, got, want)
		}
	}
	// One funding transfer (only alice starts non-zero) plus one payment.
	if r := mustClean(t, pool); r.Transfers != 2 {
		t.Fatalf("transfers = %d, want 2", r.Transfers)
	}
}

func TestRejectsUnbalancedAndOverdraft(t *testing.T) {
	l, pool := setup(t, map[string]int64{"alice": 100, "bob": 0})
	ctx := context.Background()
	if _, err := l.Transfer(ctx, "k1", "", "x", []Leg{{"alice", -10}, {"bob", 9}}); !errors.Is(err, ErrUnbalanced) {
		t.Fatalf("unbalanced: %v", err)
	}
	if _, err := l.Transfer(ctx, "k2", "", "x", []Leg{{"alice", -101}, {"bob", 101}}); !errors.Is(err, ErrInsufficientFunds) {
		t.Fatalf("overdraft: %v", err)
	}
	if _, err := l.Transfer(ctx, "k3", "", "x", []Leg{{"alice", -1}, {"nobody", 1}}); !errors.Is(err, ErrUnknownAccount) {
		t.Fatalf("unknown account: %v", err)
	}
	if got, _ := l.Balance(ctx, "alice"); got != 100 {
		t.Fatalf("alice = %d after rejected transfers", got)
	}
	mustClean(t, pool)
}

// Many concurrent random transfers between a few accounts, several of them
// trying to overdraw: the invariants must hold and no money may appear or
// disappear.
func TestConcurrentTransfersKeepInvariants(t *testing.T) {
	accts := map[string]int64{"a": 500, "b": 500, "c": 500, "d": 500, "e": 500}
	l, pool := setup(t, accts)
	// 16 goroutines contending on 5 accounts is far more contention than any
	// real workload; the default retry budget (30) is sized for production,
	// not this stress level, and can be exhausted by chance on a slower or
	// more contended CI runner even though the ledger itself is correct.
	l.MaxRetries = 200
	ctx := context.Background()
	names := []string{"a", "b", "c", "d", "e"}
	var wg sync.WaitGroup
	var mu sync.Mutex
	posted, rejected := 0, 0
	for g := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewPCG(uint64(g), 99))
			for i := range 60 {
				from, to := names[r.IntN(5)], names[r.IntN(5)]
				if from == to {
					continue
				}
				amt := int64(1 + r.IntN(200))
				_, err := l.Transfer(ctx, fmt.Sprintf("g%d-%d", g, i), "", "move", []Leg{{from, -amt}, {to, amt}})
				mu.Lock()
				switch {
				case err == nil:
					posted++
				case errors.Is(err, ErrInsufficientFunds):
					rejected++
				default:
					t.Error(err)
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	mustClean(t, pool)
	var total int64
	for _, n := range names {
		b, _ := l.Balance(ctx, n)
		total += b
	}
	if total != 2500 {
		t.Fatalf("money not conserved: total %d, want 2500", total)
	}
	t.Logf("posted=%d rejected=%d serialization retries=%d", posted, rejected, l.Retries.Load())
}

// Why SERIALIZABLE: two withdrawals of 80 from a balance of 100, interleaved
// so both read the balance before either writes. Under READ COMMITTED both
// checks pass on the stale read and the account ends at -60. Under
// SERIALIZABLE the second commit is aborted with 40001 and the balance
// stays valid.
func TestIsolationLevelDecidesOverdraft(t *testing.T) {
	for _, tc := range []struct {
		iso          pgx.TxIsoLevel
		wantNegative bool
	}{
		{pgx.ReadCommitted, true},
		{pgx.Serializable, false},
	} {
		t.Run(string(tc.iso), func(t *testing.T) {
			l, pool := setup(t, map[string]int64{"alice": 100, "shop": 0})
			ctx := context.Background()
			legs := []Leg{{"alice", -80}, {"shop", 80}}
			tx1, _ := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: tc.iso})
			tx2, _ := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: tc.iso})
			defer tx1.Rollback(ctx)
			defer tx2.Rollback(ctx)

			// Both transactions run the balance check first...
			for _, tx := range []pgx.Tx{tx1, tx2} {
				bal, _, err := Balances(ctx, tx, []string{"alice"})
				if err != nil || bal["alice"]-80 < 0 {
					t.Fatalf("check: bal=%v err=%v", bal, err)
				}
			}
			// ...then both write.
			if _, err := WriteTransfer(ctx, tx1, "w1", "", "x", legs); err != nil {
				t.Fatal(err)
			}
			if err := tx1.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			_, err := WriteTransfer(ctx, tx2, "w2", "", "x", legs)
			if err == nil {
				err = tx2.Commit(ctx)
			}
			bal, _ := l.Balance(ctx, "alice")
			r, _ := Check(ctx, pool)
			if tc.wantNegative {
				if err != nil || bal != -60 || len(r.Violations) == 0 {
					t.Fatalf("READ COMMITTED: err=%v balance=%d violations=%v; expected the overdraft to slip through", err, bal, r.Violations)
				}
				t.Logf("READ COMMITTED: balance %d, checker reports %v", bal, r.Violations)
			} else {
				if !Retryable(err) || bal != 20 || len(r.Violations) != 0 {
					t.Fatalf("SERIALIZABLE: err=%v balance=%d violations=%v; expected a 40001 abort", err, bal, r.Violations)
				}
			}
		})
	}
}

func TestCheckDetectsCorruption(t *testing.T) {
	l, pool := setup(t, map[string]int64{"alice": 100, "bob": 0})
	ctx := context.Background()
	if _, err := l.Transfer(ctx, "ok", "", "x", []Leg{{"alice", -50}, {"bob", 50}}); err != nil {
		t.Fatal(err)
	}
	// A one-sided entry, written behind the ledger's back.
	if _, err := pool.Exec(ctx, `INSERT INTO entries (transfer_id, account_id, amount) SELECT id, 'bob', 7 FROM transfers WHERE idempotency_key = 'ok'`); err != nil {
		t.Fatal(err)
	}
	r, err := Check(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	// Total off by 7, the transfer unbalanced, bob's balance disagrees with his entries.
	if len(r.Violations) != 3 {
		t.Fatalf("violations = %v, want 3", r.Violations)
	}
}
