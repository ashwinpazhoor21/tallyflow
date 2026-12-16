// Package engine is a durable workflow engine on Postgres.
//
// A workflow is a plain Go function. Every step result is appended to the
// workflow's event history; when a worker restarts a workflow it runs the
// function again from the top and answers each finished step from history
// instead of executing it (replay). Work is handed out through a task table
// claimed with FOR UPDATE SKIP LOCKED; each claim takes a lease and a new
// fencing token, and every write a worker makes is conditioned on that token.
package engine

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// Kind is the type of a history event.
type Kind string

const (
	WorkflowStarted   Kind = "WorkflowStarted"
	StepCompleted     Kind = "StepCompleted"
	StepAttemptFailed Kind = "StepAttemptFailed" // transient failure; a retry is scheduled
	StepFailed        Kind = "StepFailed"        // permanent failure; returned to workflow code
	TimerStarted      Kind = "TimerStarted"
	TimerFired        Kind = "TimerFired"
	WorkflowCompleted Kind = "WorkflowCompleted"
	WorkflowFailed    Kind = "WorkflowFailed"
)

// Event is one row of a workflow's append-only history.
type Event struct {
	Seq          int
	Kind         Kind
	Name         string
	Payload      json.RawMessage
	Error        string
	Attempt      int
	WorkerID     string
	FencingToken int64
	CreatedAt    time.Time
}

// timerPayload is stored in a TimerStarted event.
type timerPayload struct {
	FireAt     time.Time `json:"fire_at"`
	DurationMS int64     `json:"duration_ms"`
}

// ErrFenced means the worker's fencing token is no longer current: another
// worker has claimed the workflow since, so this worker must not write.
var ErrFenced = errors.New("fenced: task was claimed by a newer lease")

// StepError is returned to workflow code when a step failed permanently.
type StepError struct {
	Step    string
	Message string
}

func (e *StepError) Error() string { return fmt.Sprintf("step %q failed: %s", e.Step, e.Message) }

// NonDeterminismError means the workflow code issued a different command
// from the one recorded in history at the same position.
type NonDeterminismError struct {
	WorkflowID string
	Seq        int
	Recorded   string
	Issued     string
}

func (e *NonDeterminismError) Error() string {
	return fmt.Sprintf("non-determinism in workflow %s at event %d: history has %s, code issued %s",
		e.WorkflowID, e.Seq, e.Recorded, e.Issued)
}

// permanentError marks an activity error as not worth retrying.
type permanentError struct{ err error }

func (p permanentError) Error() string { return p.err.Error() }
func (p permanentError) Unwrap() error { return p.err }

// Permanent wraps err so the engine records the step as failed instead of
// retrying it.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return permanentError{err}
}

// IsPermanent reports whether err was wrapped with Permanent.
func IsPermanent(err error) bool {
	var p permanentError
	return errors.As(err, &p)
}
