package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

// Activity is passed to a step function. Steps are where side effects happen.
// A step can run more than once (a worker can die after the effect but before
// the result is recorded), so every effect must be keyed by IdempotencyKey.
type Activity struct {
	context.Context // cancelled if this worker loses its lease
	WorkflowID      string
	Step            string
	Attempt         int    // 1 for the first attempt of this step
	IdempotencyKey  string // stable across attempts, workers and crashes
	WorkerID        string
	FencingToken    int64
}

// runtime is what a workflow Context needs from the outside world when it
// runs past the end of recorded history. The Postgres-backed implementation
// is taskRun in worker.go; tests use a fake.
type runtime interface {
	// appendEvent appends ev (ev.Seq is already set) if and only if this
	// worker's fencing token is still current. If wake is non-nil the task is
	// released and becomes claimable again after *wake; the returned time is
	// that wake-up time (database clock).
	appendEvent(ev Event, wake *time.Duration) (Event, time.Time, error)
	// release gives the task back, claimable again after wake, without an event.
	release(wake time.Duration) error
	// now returns the database clock.
	now() (time.Time, error)
	// runActivity runs fn for the given step and attempt.
	runActivity(step string, attempt int, fn func(Activity) (json.RawMessage, error)) (json.RawMessage, error)
	// backoff picks the retry delay after a failed attempt.
	backoff(p RetryPolicy, attempt int) time.Duration
}

// unwind is panicked to stop a workflow function part-way: to yield (timer or
// retry pending), because the lease was lost, or on non-determinism. The
// runner recovers it. Workflow code must not recover panics.
type unwind struct {
	reason string // "yield", "fenced", "nondeterminism"
	err    error
}

// Context is the handle workflow code uses to run steps and timers. It is
// not safe for concurrent use; workflow code is single-threaded.
type Context struct {
	workflowID string
	history    []Event // full history, index 0 is WorkflowStarted (seq 1)
	pos        int     // index of the next recorded event to consume
	rt         runtime
	used       map[string]bool // step and timer names issued in this run
}

func newContext(workflowID string, history []Event, rt runtime) *Context {
	return &Context{workflowID: workflowID, history: history, pos: 1, rt: rt, used: map[string]bool{}}
}

// WorkflowID returns the id of the running workflow.
func (c *Context) WorkflowID() string { return c.workflowID }

// Replaying reports whether the next command will be answered from history.
func (c *Context) Replaying() bool { return c.pos < len(c.history) }

func (c *Context) nondeterminism(recorded, issued string) {
	seq := c.pos + 1
	panic(unwind{reason: "nondeterminism", err: &NonDeterminismError{
		WorkflowID: c.workflowID, Seq: seq, Recorded: recorded, Issued: issued}})
}

func describe(ev Event) string { return fmt.Sprintf("%s(%q)", ev.Kind, ev.Name) }

// claimName rejects a second command with the same name in one run: names
// are part of the idempotency key and of replay matching.
func (c *Context) claimName(kind, name string) {
	if c.used[name] {
		panic(unwind{reason: "nondeterminism", err: fmt.Errorf("workflow %s issued %s %q twice; names must be unique", c.workflowID, kind, name)})
	}
	c.used[name] = true
}

// appendLive records a new event at the end of history. On ErrFenced the
// workflow is unwound: some other worker owns it now.
func (c *Context) appendLive(ev Event, wake *time.Duration) (Event, time.Time) {
	ev.Seq = len(c.history) + 1
	stored, wakeAt, err := c.rt.appendEvent(ev, wake)
	if err != nil {
		panic(unwind{reason: "fenced", err: err})
	}
	c.history = append(c.history, stored)
	c.pos = len(c.history)
	return stored, wakeAt
}

// step is the untyped core of Step.
func (c *Context) step(name string, policy RetryPolicy, fn func(Activity) (json.RawMessage, error)) (json.RawMessage, error) {
	c.claimName("step", name)
	failedAttempts := 0
	// Replay: consume this step's recorded events.
	for c.pos < len(c.history) {
		ev := c.history[c.pos]
		if ev.Name != name || (ev.Kind != StepCompleted && ev.Kind != StepFailed && ev.Kind != StepAttemptFailed) {
			c.nondeterminism(describe(ev), fmt.Sprintf("Step(%q)", name))
		}
		c.pos++
		switch ev.Kind {
		case StepAttemptFailed:
			failedAttempts = ev.Attempt
		case StepCompleted:
			return ev.Payload, nil
		case StepFailed:
			return nil, &StepError{Step: name, Message: ev.Error}
		}
	}
	// Live: history has nothing more for this step, so execute it.
	attempt := failedAttempts + 1
	res, err := c.rt.runActivity(name, attempt, fn)
	if err == nil {
		c.appendLive(Event{Kind: StepCompleted, Name: name, Payload: res, Attempt: attempt}, nil)
		return res, nil
	}
	if err == ErrFenced {
		panic(unwind{reason: "fenced", err: err})
	}
	if IsPermanent(err) || attempt >= policy.MaxAttempts {
		c.appendLive(Event{Kind: StepFailed, Name: name, Error: err.Error(), Attempt: attempt}, nil)
		return nil, &StepError{Step: name, Message: err.Error()}
	}
	wake := c.rt.backoff(policy, attempt)
	c.appendLive(Event{Kind: StepAttemptFailed, Name: name, Error: err.Error(), Attempt: attempt}, &wake)
	panic(unwind{reason: "yield"})
}

// Step runs fn as a durable step named name. If history already holds the
// step's result, fn is not called and the recorded result is returned. A
// transient error schedules a retry with backoff; an error wrapped with
// Permanent, or running out of attempts, makes Step return a *StepError.
//
// The live result is round-tripped through JSON so the value workflow code
// sees is identical whether the step just ran or was replayed.
func Step[T any](c *Context, name string, fn func(Activity) (T, error), policy ...RetryPolicy) (T, error) {
	p := DefaultRetry
	if len(policy) > 0 {
		p = policy[0]
	}
	var zero T
	raw, err := c.step(name, p, func(a Activity) (json.RawMessage, error) {
		v, err := fn(a)
		if err != nil {
			return nil, err
		}
		return json.Marshal(v)
	})
	if err != nil {
		return zero, err
	}
	var out T
	if err := json.Unmarshal(raw, &out); err != nil {
		panic(unwind{reason: "nondeterminism", err: fmt.Errorf("step %q: recorded result does not decode: %w", name, err)})
	}
	return out, nil
}

// Sleep is a durable timer: the workflow resumes no earlier than d after the
// timer was first started, even if every worker restarts in between.
func (c *Context) Sleep(name string, d time.Duration) {
	c.claimName("timer", name)
	if c.pos < len(c.history) {
		ev := c.history[c.pos]
		if ev.Kind != TimerStarted || ev.Name != name {
			c.nondeterminism(describe(ev), fmt.Sprintf("Sleep(%q)", name))
		}
		c.pos++
		var tp timerPayload
		if err := json.Unmarshal(ev.Payload, &tp); err != nil {
			panic(unwind{reason: "nondeterminism", err: fmt.Errorf("timer %q: bad payload: %w", name, err)})
		}
		if c.pos < len(c.history) {
			next := c.history[c.pos]
			if next.Kind != TimerFired || next.Name != name {
				c.nondeterminism(describe(next), fmt.Sprintf("TimerFired(%q)", name))
			}
			c.pos++
			return
		}
		// Started but not yet fired: fire it now if its time has come.
		now, err := c.rt.now()
		if err != nil {
			panic(unwind{reason: "fenced", err: err})
		}
		if !now.Before(tp.FireAt) {
			c.appendLive(Event{Kind: TimerFired, Name: name}, nil)
			return
		}
		if err := c.rt.release(tp.FireAt.Sub(now)); err != nil {
			panic(unwind{reason: "fenced", err: err})
		}
		panic(unwind{reason: "yield"})
	}
	// Live: record the timer and release the task until it fires.
	ev := Event{Kind: TimerStarted, Name: name}
	ev.Payload, _ = json.Marshal(timerPayload{DurationMS: d.Milliseconds()}) // fire_at filled by the store
	c.appendLive(ev, &d)
	panic(unwind{reason: "yield"})
}

// finish checks that the workflow consumed all of its history. A workflow
// that returns while recorded events remain has diverged from its history.
func (c *Context) finish() {
	if c.pos < len(c.history) {
		c.nondeterminism(describe(c.history[c.pos]), "return")
	}
}
