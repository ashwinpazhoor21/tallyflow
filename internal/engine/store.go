package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Store holds the engine's Postgres access. All SQL lives here.
type Store struct {
	Pool *pgxpool.Pool
}

func secs(d time.Duration) float64 { return d.Seconds() }

// Submit creates a workflow, its first history event and its task in one
// transaction. Submitting the same id twice is a no-op (created = false), so
// clients can retry a submit safely.
func (s *Store) Submit(ctx context.Context, id, typ string, input any) (created bool, err error) {
	raw, err := json.Marshal(input)
	if err != nil {
		return false, err
	}
	err = pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `INSERT INTO workflows (id, type, input) VALUES ($1, $2, $3) ON CONFLICT (id) DO NOTHING`, id, typ, raw)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return nil
		}
		created = true
		if _, err := tx.Exec(ctx, `INSERT INTO history (workflow_id, seq, kind, payload) VALUES ($1, 1, $2, $3)`, id, WorkflowStarted, raw); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO tasks (workflow_id) VALUES ($1)`, id)
		return err
	})
	return created, err
}

// Claim is one claimed task.
type Claim struct {
	WorkflowID string
	Token      int64
	ClaimedAt  time.Time // database clock
}

// Claim leases up to limit ready tasks to worker. SKIP LOCKED makes
// concurrent claimers skip rows another claimer has locked instead of
// waiting on them, so N workers never block one another or take the same
// row. Each claim increments the fencing token.
func (s *Store) Claim(ctx context.Context, worker string, lease time.Duration, limit int) ([]Claim, error) {
	rows, err := s.Pool.Query(ctx, `
		WITH c AS (
			SELECT workflow_id FROM tasks
			WHERE state = 'ready' AND visible_at <= now()
			ORDER BY visible_at
			LIMIT $3
			FOR UPDATE SKIP LOCKED
		)
		UPDATE tasks t
		SET lease_owner = $1,
		    visible_at = now() + make_interval(secs => $2),
		    fencing_token = t.fencing_token + 1,
		    claims = t.claims + 1
		FROM c WHERE t.workflow_id = c.workflow_id
		RETURNING t.workflow_id, t.fencing_token, now()`, worker, secs(lease), limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Claim, error) {
		var c Claim
		err := r.Scan(&c.WorkflowID, &c.Token, &c.ClaimedAt)
		return c, err
	})
}

// Load returns a workflow's type and full history. Call it after Claim: any
// write by an older lease holder either committed before the claim (and is
// visible here) or will be rejected by the fencing check.
func (s *Store) Load(ctx context.Context, workflowID string) (typ string, history []Event, err error) {
	if err := s.Pool.QueryRow(ctx, `SELECT type FROM workflows WHERE id = $1`, workflowID).Scan(&typ); err != nil {
		return "", nil, err
	}
	history, err = s.History(ctx, workflowID)
	return typ, history, err
}

// History returns a workflow's events in order.
func (s *Store) History(ctx context.Context, workflowID string) ([]Event, error) {
	rows, err := s.Pool.Query(ctx, `
		SELECT seq, kind, name, payload, coalesce(error, ''), attempt, worker_id, fencing_token, created_at
		FROM history WHERE workflow_id = $1 ORDER BY seq`, workflowID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Event, error) {
		var e Event
		var kind string
		err := r.Scan(&e.Seq, &kind, &e.Name, &e.Payload, &e.Error, &e.Attempt, &e.WorkerID, &e.FencingToken, &e.CreatedAt)
		e.Kind = Kind(kind)
		return e, err
	})
}

// fence locks the task row and checks the token in one statement. Zero rows
// means another worker has claimed the task since (or it is finished), so
// the caller must not write. The UPDATE also renews the lease, or, when
// wake is set, releases the task until now + wake.
func fence(ctx context.Context, tx pgx.Tx, workflowID string, token int64, lease time.Duration, wake *time.Duration) (time.Time, error) {
	var visibleAt time.Time
	var err error
	if wake == nil {
		err = tx.QueryRow(ctx, `
			UPDATE tasks SET visible_at = now() + make_interval(secs => $3)
			WHERE workflow_id = $1 AND fencing_token = $2 AND state = 'ready'
			RETURNING visible_at`, workflowID, token, secs(lease)).Scan(&visibleAt)
	} else {
		err = tx.QueryRow(ctx, `
			UPDATE tasks SET visible_at = clock_timestamp() + make_interval(secs => $3), lease_owner = NULL
			WHERE workflow_id = $1 AND fencing_token = $2 AND state = 'ready'
			RETURNING visible_at`, workflowID, token, secs(*wake)).Scan(&visibleAt)
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, ErrFenced
	}
	return visibleAt, err
}

const insertEvent = `
	INSERT INTO history (workflow_id, seq, kind, name, payload, error, attempt, worker_id, fencing_token)
	VALUES ($1, $2, $3, $4, $5, NULLIF($6, ''), $7, $8, $9)
	RETURNING created_at`

// Append writes one event if token is still current. With wake set, it also
// releases the task until the wake time, atomically with the event.
func (s *Store) Append(ctx context.Context, workflowID string, token int64, worker string, lease time.Duration, ev Event, wake *time.Duration) (Event, time.Time, error) {
	var wakeAt time.Time
	err := pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		var err error
		wakeAt, err = fence(ctx, tx, workflowID, token, lease, wake)
		if err != nil {
			return err
		}
		if ev.Kind == TimerStarted {
			var tp timerPayload
			_ = json.Unmarshal(ev.Payload, &tp)
			tp.FireAt = wakeAt
			ev.Payload, _ = json.Marshal(tp)
		}
		ev.WorkerID, ev.FencingToken = worker, token
		return tx.QueryRow(ctx, insertEvent, workflowID, ev.Seq, ev.Kind, ev.Name, nullJSON(ev.Payload), ev.Error,
			ev.Attempt, worker, token).Scan(&ev.CreatedAt)
	})
	return ev, wakeAt, err
}

// Release gives the task back until now + wake, without an event.
func (s *Store) Release(ctx context.Context, workflowID string, token int64, wake time.Duration) error {
	return pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		_, err := fence(ctx, tx, workflowID, token, 0, &wake)
		return err
	})
}

// Finish appends the final event, marks the task done and records the
// workflow's outcome, all in one fenced transaction.
func (s *Store) Finish(ctx context.Context, workflowID string, token int64, worker string, ev Event) error {
	status := "completed"
	if ev.Kind == WorkflowFailed {
		status = "failed"
	}
	return pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `
			UPDATE tasks SET state = 'done', lease_owner = NULL
			WHERE workflow_id = $1 AND fencing_token = $2 AND state = 'ready'`, workflowID, token)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return ErrFenced
		}
		if _, err := tx.Exec(ctx, insertEvent, workflowID, ev.Seq, ev.Kind, ev.Name, nullJSON(ev.Payload), ev.Error, 0, worker, token); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `
			UPDATE workflows SET status = $2, result = $3, error = NULLIF($4, ''), finished_at = clock_timestamp()
			WHERE id = $1`, workflowID, status, nullJSON(ev.Payload), ev.Error)
		return err
	})
}

// Block parks a workflow whose code no longer matches its history (or that
// panicked). It stays blocked for an operator; it is not retried.
func (s *Store) Block(ctx context.Context, workflowID string, token int64, reason string) error {
	return pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `
			UPDATE tasks SET state = 'blocked', lease_owner = NULL
			WHERE workflow_id = $1 AND fencing_token = $2 AND state = 'ready'`, workflowID, token)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return ErrFenced
		}
		_, err = tx.Exec(ctx, `UPDATE workflows SET status = 'blocked', error = $2 WHERE id = $1`, workflowID, reason)
		return err
	})
}

// Heartbeat extends the lease. It fails with ErrFenced once another worker
// has claimed the task.
func (s *Store) Heartbeat(ctx context.Context, workflowID string, token int64, lease time.Duration) error {
	tag, err := s.Pool.Exec(ctx, `
		UPDATE tasks SET visible_at = now() + make_interval(secs => $3)
		WHERE workflow_id = $1 AND fencing_token = $2 AND state = 'ready' AND lease_owner IS NOT NULL`,
		workflowID, token, secs(lease))
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrFenced
	}
	return nil
}

// Now returns the database clock. All lease and timer arithmetic uses the
// database clock, so worker clocks never need to agree.
func (s *Store) Now(ctx context.Context) (time.Time, error) {
	var t time.Time
	err := s.Pool.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&t)
	return t, err
}

func nullJSON(b json.RawMessage) any {
	if len(b) == 0 {
		return nil
	}
	return []byte(b)
}

// WorkflowStatus returns a workflow's status, result and error.
func (s *Store) WorkflowStatus(ctx context.Context, id string) (status string, result json.RawMessage, errText string, err error) {
	err = s.Pool.QueryRow(ctx, `SELECT status, result, coalesce(error, '') FROM workflows WHERE id = $1`, id).Scan(&status, &result, &errText)
	if err != nil {
		err = fmt.Errorf("workflow %s: %w", id, err)
	}
	return
}

// ConfigurePool sets session settings every worker connection needs.
//
// idle_in_transaction_session_timeout: a worker paused (GC, SIGSTOP, VM
// stall) between BEGIN and COMMIT keeps its row lock on the task. Claimers
// use SKIP LOCKED, so they skip that row, and the workflow cannot move to
// another worker even after the lease expires: leases and fencing only help
// once the lock is gone. With this timeout Postgres ends such a session
// after one lease length, the lock is released, and the paused worker's
// commit fails when it wakes.
func ConfigurePool(cfg *pgxpool.Config, lease time.Duration) {
	if cfg.ConnConfig.RuntimeParams == nil {
		cfg.ConnConfig.RuntimeParams = map[string]string{}
	}
	cfg.ConnConfig.RuntimeParams["idle_in_transaction_session_timeout"] = fmt.Sprint(lease.Milliseconds())
}
