package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"
)

// WorkflowFunc is a registered workflow: input JSON in, result out.
type WorkflowFunc func(c *Context, input json.RawMessage) (any, error)

// Registry maps workflow type names to code.
type Registry struct{ fns map[string]WorkflowFunc }

func NewRegistry() *Registry { return &Registry{fns: map[string]WorkflowFunc{}} }

// Register adds a typed workflow function.
func Register[In, Out any](r *Registry, name string, fn func(*Context, In) (Out, error)) {
	r.fns[name] = func(c *Context, raw json.RawMessage) (any, error) {
		var in In
		if err := json.Unmarshal(raw, &in); err != nil {
			return nil, fmt.Errorf("decode input: %w", err)
		}
		return fn(c, in)
	}
}

// Worker claims tasks and runs workflows.
type Worker struct {
	Store       *Store
	Registry    *Registry
	ID          string
	Concurrency int           // workflows run at once
	Lease       time.Duration // how long a claim lasts without a heartbeat
	Poll        time.Duration // idle wait between empty claims
	Log         *slog.Logger

	// UnsafeIdempotencyKeys makes the idempotency key change on every
	// attempt and every claim. It exists only as a negative control for the
	// checker: with it on, re-executed steps must show up as duplicates.
	UnsafeIdempotencyKeys bool

	rngMu sync.Mutex
	rng   *rand.Rand
}

func (w *Worker) defaults() {
	if w.Concurrency <= 0 {
		w.Concurrency = 8
	}
	if w.Lease <= 0 {
		w.Lease = time.Second
	}
	if w.Poll <= 0 {
		w.Poll = 20 * time.Millisecond
	}
	if w.Log == nil {
		w.Log = slog.Default()
	}
	if w.rng == nil {
		w.rng = rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))
	}
}

// Run claims and runs workflows until ctx is cancelled, then waits for the
// workflows in flight to stop at their next step boundary.
func (w *Worker) Run(ctx context.Context) error {
	w.defaults()
	slots := make(chan struct{}, w.Concurrency)
	var wg sync.WaitGroup
	defer wg.Wait()
	for ctx.Err() == nil {
		free := w.Concurrency - len(slots)
		if free == 0 {
			select {
			case slots <- struct{}{}: // wait for one slot to free up
				<-slots
			case <-ctx.Done():
			}
			continue
		}
		claims, err := w.Store.Claim(ctx, w.ID, w.Lease, free)
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			w.Log.Warn("claim failed", "event", "claim_error", "err", err)
			w.sleep(ctx, w.Poll)
			continue
		}
		if len(claims) == 0 {
			w.sleep(ctx, w.Poll)
			continue
		}
		for _, cl := range claims {
			slots <- struct{}{}
			wg.Add(1)
			go func(cl Claim) {
				defer wg.Done()
				defer func() { <-slots }()
				w.RunTask(context.WithoutCancel(ctx), cl)
			}(cl)
		}
	}
	return nil
}

func (w *Worker) sleep(ctx context.Context, d time.Duration) {
	// Jitter so idle workers do not poll in lockstep.
	w.rngMu.Lock()
	d = d/2 + time.Duration(w.rng.Int64N(int64(d)+1))
	w.rngMu.Unlock()
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
	}
}

// RunTask replays and advances one claimed workflow.
func (w *Worker) RunTask(ctx context.Context, cl Claim) {
	w.defaults()
	log := w.Log.With("workflow", cl.WorkflowID, "token", cl.Token)
	typ, history, err := w.Store.Load(ctx, cl.WorkflowID)
	if err != nil {
		log.Warn("load failed", "event", "load_error", "err", err)
		return // the lease will expire and the task will be claimed again
	}
	fn, ok := w.Registry.fns[typ]
	if !ok {
		log.Error("unknown workflow type", "event", "unknown_type", "type", typ)
		_ = w.Store.Block(ctx, cl.WorkflowID, cl.Token, "unknown workflow type "+typ)
		return
	}
	if len(history) == 0 || history[0].Kind != WorkflowStarted {
		_ = w.Store.Block(ctx, cl.WorkflowID, cl.Token, "history does not start with WorkflowStarted")
		return
	}

	// Heartbeat for as long as this task runs. If the heartbeat finds the
	// token stale, cancel the activity so it stops early; its result will be
	// rejected by the fencing check anyway.
	actCtx, cancelAct := context.WithCancel(ctx)
	hbDone := make(chan struct{})
	hbStop := make(chan struct{})
	go func() {
		defer close(hbDone)
		t := time.NewTicker(w.Lease / 3)
		defer t.Stop()
		for {
			select {
			case <-hbStop:
				return
			case <-t.C:
				if err := w.Store.Heartbeat(ctx, cl.WorkflowID, cl.Token, w.Lease); err != nil {
					if errors.Is(err, ErrFenced) {
						log.Warn("lease lost", "event", "lease_lost")
						cancelAct()
						return
					}
					log.Warn("heartbeat failed", "event", "heartbeat_error", "err", err)
				}
			}
		}
	}()
	stopHeartbeat := func() {
		select {
		case <-hbStop:
		default:
			close(hbStop)
		}
		<-hbDone
	}
	defer cancelAct()
	defer stopHeartbeat()

	run := &taskRun{w: w, ctx: ctx, actCtx: actCtx, claim: cl, stopHeartbeat: stopHeartbeat}
	c := newContext(cl.WorkflowID, history, run)
	result, wfErr, uw := runWorkflow(c, fn, history[0].Payload)
	if uw != nil {
		switch uw.reason {
		case "yield":
			return
		case "fenced":
			log.Warn("stale lease: write rejected", "event", "fenced", "err", uw.err)
			return
		default: // nondeterminism or panic
			log.Error("workflow blocked", "event", "blocked", "err", uw.err)
			stopHeartbeat()
			if err := w.Store.Block(ctx, cl.WorkflowID, cl.Token, uw.err.Error()); err != nil && !errors.Is(err, ErrFenced) {
				log.Error("block failed", "err", err)
			}
			return
		}
	}
	final := Event{Seq: len(c.history) + 1, Kind: WorkflowCompleted}
	if wfErr != nil {
		final.Kind, final.Error = WorkflowFailed, wfErr.Error()
	}
	if result != nil {
		if raw, err := json.Marshal(result); err == nil {
			final.Payload = raw
		}
	}
	stopHeartbeat()
	if err := w.Store.Finish(ctx, cl.WorkflowID, cl.Token, w.ID, final); err != nil {
		if errors.Is(err, ErrFenced) {
			log.Warn("stale lease: finish rejected", "event", "fenced")
			return
		}
		log.Warn("finish failed", "event", "finish_error", "err", err)
	}
}

// runWorkflow calls fn and converts an unwind panic into a value. Any other
// panic is reported as a blocking error rather than crashing the worker.
func runWorkflow(c *Context, fn WorkflowFunc, input json.RawMessage) (result any, err error, uw *unwind) {
	defer func() {
		if r := recover(); r != nil {
			if u, ok := r.(unwind); ok {
				uw = &u
				return
			}
			uw = &unwind{reason: "panic", err: fmt.Errorf("workflow panicked: %v", r)}
		}
	}()
	result, err = fn(c, input)
	c.finish()
	return result, err, nil
}

// taskRun is the Postgres-backed runtime for one claimed task.
type taskRun struct {
	w             *Worker
	ctx           context.Context
	actCtx        context.Context
	claim         Claim
	stopHeartbeat func()
}

func (t *taskRun) appendEvent(ev Event, wake *time.Duration) (Event, time.Time, error) {
	if wake != nil {
		t.stopHeartbeat() // a heartbeat after the release would undo it
	}
	return t.w.Store.Append(t.ctx, t.claim.WorkflowID, t.claim.Token, t.w.ID, t.w.Lease, ev, wake)
}

func (t *taskRun) release(wake time.Duration) error {
	t.stopHeartbeat()
	return t.w.Store.Release(t.ctx, t.claim.WorkflowID, t.claim.Token, wake)
}

func (t *taskRun) now() (time.Time, error) { return t.w.Store.Now(t.ctx) }

func (t *taskRun) backoff(p RetryPolicy, attempt int) time.Duration {
	t.w.rngMu.Lock()
	defer t.w.rngMu.Unlock()
	return p.Backoff(attempt, t.w.rng)
}

func (t *taskRun) runActivity(step string, attempt int, fn func(Activity) (json.RawMessage, error)) (res json.RawMessage, err error) {
	key := t.claim.WorkflowID + "/" + step
	if t.w.UnsafeIdempotencyKeys {
		key = fmt.Sprintf("%s/%d/%d", key, t.claim.Token, attempt)
	}
	a := Activity{
		Context: t.actCtx, WorkflowID: t.claim.WorkflowID, Step: step, Attempt: attempt,
		IdempotencyKey: key, WorkerID: t.w.ID, FencingToken: t.claim.Token,
	}
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("activity panicked: %v", r)
		}
	}()
	res, err = fn(a)
	if t.actCtx.Err() != nil {
		// The heartbeat saw a newer claim. Whatever fn did, its result must
		// not be recorded by this worker.
		return nil, ErrFenced
	}
	return res, err
}
