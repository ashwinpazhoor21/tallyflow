package ledger

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Report is the result of an invariant check over one consistent snapshot.
type Report struct {
	Transfers  int64    `json:"transfers"`
	Entries    int64    `json:"entries"`
	Violations []string `json:"violations"`
}

// Check verifies the ledger invariants in one REPEATABLE READ snapshot, so
// it can run while transfers are being posted:
//   - all entries sum to zero (debits equal credits),
//   - every transfer's entries sum to zero and it has at least two,
//   - every account's balance equals the sum of its entries,
//   - no ordinary account is negative.
func Check(ctx context.Context, pool *pgxpool.Pool) (Report, error) {
	var r Report
	err := pgx.BeginTxFunc(ctx, pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		var total int64
		if err := tx.QueryRow(ctx, `SELECT (SELECT count(*) FROM transfers), count(*), coalesce(sum(amount), 0) FROM entries`).
			Scan(&r.Transfers, &r.Entries, &total); err != nil {
			return err
		}
		if total != 0 {
			r.Violations = append(r.Violations, fmt.Sprintf("entries sum to %d, not 0", total))
		}
		queries := []struct{ sql, format string }{
			{`SELECT t.id::text, coalesce(sum(e.amount), 0), count(e.id) FROM transfers t LEFT JOIN entries e ON e.transfer_id = t.id
			  GROUP BY t.id HAVING coalesce(sum(e.amount), 0) <> 0 OR count(e.id) < 2`,
				"transfer %s unbalanced: sum %d over %d entries"},
			{`SELECT a.id, a.balance, coalesce(s.total, 0) FROM accounts a
			  LEFT JOIN (SELECT account_id, sum(amount) AS total FROM entries GROUP BY account_id) s ON s.account_id = a.id
			  WHERE a.balance <> coalesce(s.total, 0)`,
				"account %s balance %d but entries sum to %d"},
			{`SELECT a.id, a.balance, (SELECT coalesce(sum(amount), 0) FROM entries e WHERE e.account_id = a.id)
			  FROM accounts a WHERE a.balance < 0 AND NOT a.allow_negative`,
				"account %s is negative: balance %d, entries sum %d"},
		}
		for _, q := range queries {
			rows, err := tx.Query(ctx, q.sql)
			if err != nil {
				return err
			}
			for rows.Next() {
				var id string
				var a, b int64
				if err := rows.Scan(&id, &a, &b); err != nil {
					rows.Close()
					return err
				}
				r.Violations = append(r.Violations, fmt.Sprintf(q.format, id, a, b))
			}
			rows.Close()
			if err := rows.Err(); err != nil {
				return err
			}
		}
		return nil
	})
	return r, err
}
