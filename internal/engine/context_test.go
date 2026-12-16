package engine

import (
	"encoding/json"
	"errors"
	"math/rand/v2"
	"strings"
	"testing"
	"time"
)

// fakeRuntime is an in-memory runtime: no database, a settable clock.
type fakeRuntime struct {
	clock     time.Time
	appended  []Event
	released  []time.Duration
	calls     map[string]int // activity executions per step
	fenceNext bool           // make the next append fail with ErrFenced
}

func newFake() *fakeRuntime {
	return &fakeRuntime{clock: time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC), calls: map[string]int{}}
}

func (f *fakeRuntime) appendEvent(ev Event, wake *time.Duration) (Event, time.Time, error) {
	if f.fenceNext {
		return Event{}, time.Time{}, ErrFenced
	}
	var wakeAt time.Time
	if wake != nil {
		wakeAt = f.clock.Add(*wake)
	}
	if ev.Kind == TimerStarted {
		var tp timerPayload
		_ = json.Unmarshal(ev.Payload, &tp)
		tp.FireAt = wakeAt
		ev.Payload, _ = json.Marshal(tp)
	}
	ev.CreatedAt = f.clock
	f.appended = append(f.appended, ev)
	return ev, wakeAt, nil
}
func (f *fakeRuntime) release(wake time.Duration) error {
	f.released = append(f.released, wake)
	return nil
}
func (f *fakeRuntime) now() (time.Time, error) { return f.clock, nil }
func (f *fakeRuntime) backoff(p RetryPolicy, attempt int) time.Duration {
	return p.Backoff(attempt, rand.New(rand.NewPCG(1, 2)))
}
func (f *fakeRuntime) runActivity(step string, attempt int, fn func(Activity) (json.RawMessage, error)) (json.RawMessage, error) {
	f.calls[step]++
	return fn(Activity{WorkflowID: "wf", Step: step, Attempt: attempt, IdempotencyKey: "wf/" + step})
}

func started() []Event {
	return []Event{{Seq: 1, Kind: WorkflowStarted, Payload: json.RawMessage(`{}`)}}
}

// run executes wf against history with rt and returns the outcome.
func run(t *testing.T, history []Event, rt *fakeRuntime, wf func(c *Context) (any, error)) (any, error, *unwind) {
	t.Helper()
	c := newContext("wf", history, rt)
	return runWorkflow(c, func(c *Context, _ json.RawMessage) (any, error) { return wf(c) }, history[0].Payload)
}

func threeSteps(c *Context) (any, error) {
	total := 0
	for _, name := range []string{"a", "b", "c"} {
		n, err := Step(c, name, func(a Activity) (int, error) { return len(a.Step) * 10, nil })
		if err != nil {
			return nil, err
		}
		total += n
	}
	return total, nil
}

func TestFreshRunExecutesEveryStep(t *testing.T) {
	rt := newFake()
	res, err, uw := run(t, started(), rt, threeSteps)
	if uw != nil || err != nil {
		t.Fatalf("unexpected unwind=%v err=%v", uw, err)
	}
	if res != 30 {
		t.Fatalf("result = %v, want 30", res)
	}
	if len(rt.appended) != 3 {
		t.Fatalf("appended %d events, want 3", len(rt.appended))
	}
	for i, ev := range rt.appended {
		if ev.Seq != i+2 || ev.Kind != StepCompleted {
			t.Fatalf("event %d = %+v", i, ev)
		}
	}
}

// A restarted worker must not execute steps that are already in history.
func TestReplaySkipsFinishedSteps(t *testing.T) {
	h := append(started(),
		Event{Seq: 2, Kind: StepCompleted, Name: "a", Payload: json.RawMessage(`10`)},
		Event{Seq: 3, Kind: StepCompleted, Name: "b", Payload: json.RawMessage(`10`)},
	)
	rt := newFake()
	res, err, uw := run(t, h, rt, threeSteps)
	if uw != nil || err != nil {
		t.Fatalf("unexpected unwind=%v err=%v", uw, err)
	}
	if rt.calls["a"] != 0 || rt.calls["b"] != 0 || rt.calls["c"] != 1 {
		t.Fatalf("activity calls = %v, want only c once", rt.calls)
	}
	if res != 30 || len(rt.appended) != 1 || rt.appended[0].Seq != 4 {
		t.Fatalf("res=%v appended=%+v", res, rt.appended)
	}
}

// The recorded result wins over what the activity would return now.
func TestReplayReturnsRecordedValue(t *testing.T) {
	h := append(started(), Event{Seq: 2, Kind: StepCompleted, Name: "a", Payload: json.RawMessage(`999`)})
	rt := newFake()
	res, _, _ := run(t, h, rt, func(c *Context) (any, error) {
		return Step(c, "a", func(Activity) (int, error) { return 1, nil })
	})
	if res != 999 {
		t.Fatalf("result = %v, want the recorded 999", res)
	}
}

// Code that issues steps in a different order (time, randomness, map
// iteration) is caught at the first mismatching event.
func TestNonDeterminismDetected(t *testing.T) {
	h := append(started(), Event{Seq: 2, Kind: StepCompleted, Name: "a", Payload: json.RawMessage(`10`)})
	rt := newFake()
	_, _, uw := run(t, h, rt, func(c *Context) (any, error) {
		// Simulates code that branched on something not in history.
		return Step(c, "b", func(Activity) (int, error) { return 1, nil })
	})
	if uw == nil || uw.reason != "nondeterminism" {
		t.Fatalf("unwind = %+v, want nondeterminism", uw)
	}
	var nd *NonDeterminismError
	if !errors.As(uw.err, &nd) || nd.Seq != 2 || !strings.Contains(nd.Recorded, `"a"`) {
		t.Fatalf("err = %v", uw.err)
	}
	if rt.calls["b"] != 0 || len(rt.appended) != 0 {
		t.Fatal("a diverged workflow must not execute or record anything")
	}
}

func TestMapOrderNonDeterminismDetected(t *testing.T) {
	// History recorded "x" then "y"; replaying code visits "y" first.
	h := append(started(),
		Event{Seq: 2, Kind: StepCompleted, Name: "x", Payload: json.RawMessage(`1`)},
		Event{Seq: 3, Kind: StepCompleted, Name: "y", Payload: json.RawMessage(`1`)})
	_, _, uw := run(t, h, newFake(), func(c *Context) (any, error) {
		for _, k := range []string{"y", "x"} {
			if _, err := Step(c, k, func(Activity) (int, error) { return 1, nil }); err != nil {
				return nil, err
			}
		}
		return nil, nil
	})
	if uw == nil || uw.reason != "nondeterminism" {
		t.Fatalf("unwind = %+v, want nondeterminism", uw)
	}
}

func TestReturningEarlyWithUnconsumedHistoryIsNonDeterminism(t *testing.T) {
	h := append(started(), Event{Seq: 2, Kind: StepCompleted, Name: "a", Payload: json.RawMessage(`1`)})
	_, _, uw := run(t, h, newFake(), func(c *Context) (any, error) { return nil, nil })
	if uw == nil || uw.reason != "nondeterminism" {
		t.Fatalf("unwind = %+v, want nondeterminism", uw)
	}
}

func TestDuplicateStepNameRejected(t *testing.T) {
	_, _, uw := run(t, started(), newFake(), func(c *Context) (any, error) {
		Step(c, "a", func(Activity) (int, error) { return 1, nil })
		return Step(c, "a", func(Activity) (int, error) { return 1, nil })
	})
	if uw == nil || uw.reason != "nondeterminism" {
		t.Fatalf("unwind = %+v, want nondeterminism", uw)
	}
}

func TestTransientFailureSchedulesRetryThenReplaysAttemptCount(t *testing.T) {
	rt := newFake()
	fail := func(Activity) (int, error) { return 0, errors.New("timeout") }
	_, _, uw := run(t, started(), rt, func(c *Context) (any, error) { return Step(c, "a", fail) })
	if uw == nil || uw.reason != "yield" {
		t.Fatalf("unwind = %+v, want yield", uw)
	}
	if len(rt.appended) != 1 || rt.appended[0].Kind != StepAttemptFailed || rt.appended[0].Attempt != 1 {
		t.Fatalf("appended = %+v", rt.appended)
	}
	// Second claim: history now has the failed attempt; the retry is attempt 2.
	h := append(started(), rt.appended[0])
	rt2 := newFake()
	var sawAttempt int
	res, err, uw := run(t, h, rt2, func(c *Context) (any, error) {
		return Step(c, "a", func(a Activity) (int, error) { sawAttempt = a.Attempt; return 7, nil })
	})
	if uw != nil || err != nil || res != 7 || sawAttempt != 2 {
		t.Fatalf("res=%v err=%v uw=%v attempt=%d", res, err, uw, sawAttempt)
	}
}

func TestPermanentFailureReturnsStepError(t *testing.T) {
	rt := newFake()
	_, err, uw := run(t, started(), rt, func(c *Context) (any, error) {
		_, err := Step(c, "a", func(Activity) (int, error) { return 0, Permanent(errors.New("declined")) })
		return nil, err
	})
	var se *StepError
	if uw != nil || !errors.As(err, &se) || se.Step != "a" {
		t.Fatalf("err=%v uw=%v", err, uw)
	}
	if len(rt.appended) != 1 || rt.appended[0].Kind != StepFailed {
		t.Fatalf("appended = %+v", rt.appended)
	}
	// Replayed, the failure comes back from history without running anything.
	rt2 := newFake()
	_, err, _ = run(t, append(started(), rt.appended[0]), rt2, func(c *Context) (any, error) {
		_, err := Step(c, "a", func(Activity) (int, error) { return 1, nil })
		return nil, err
	})
	if !errors.As(err, &se) || rt2.calls["a"] != 0 {
		t.Fatalf("replayed err=%v calls=%v", err, rt2.calls)
	}
}

func TestRetriesExhaustedBecomeStepFailed(t *testing.T) {
	p := RetryPolicy{MaxAttempts: 2, Base: time.Millisecond, Max: time.Millisecond}
	h := append(started(), Event{Seq: 2, Kind: StepAttemptFailed, Name: "a", Attempt: 1, Error: "x"})
	rt := newFake()
	_, err, uw := run(t, h, rt, func(c *Context) (any, error) {
		_, err := Step(c, "a", func(Activity) (int, error) { return 0, errors.New("still down") }, p)
		return nil, err
	})
	if uw != nil || err == nil || rt.appended[0].Kind != StepFailed || rt.appended[0].Attempt != 2 {
		t.Fatalf("err=%v uw=%v appended=%+v", err, uw, rt.appended)
	}
}

func TestTimerYieldsThenFires(t *testing.T) {
	wf := func(c *Context) (any, error) {
		c.Sleep("settle", 5*time.Second)
		return Step(c, "after", func(Activity) (int, error) { return 1, nil })
	}
	rt := newFake()
	_, _, uw := run(t, started(), rt, wf)
	if uw == nil || uw.reason != "yield" || len(rt.appended) != 1 || rt.appended[0].Kind != TimerStarted {
		t.Fatalf("uw=%+v appended=%+v", uw, rt.appended)
	}
	h := append(started(), rt.appended[0])

	// Claimed again too early (for example the lease expired after a crash):
	// the timer must not fire; the task is released until fire time.
	early := newFake()
	early.clock = rt.clock.Add(2 * time.Second)
	_, _, uw = run(t, h, early, wf)
	if uw == nil || uw.reason != "yield" || len(early.appended) != 0 || len(early.released) != 1 || early.released[0] != 3*time.Second {
		t.Fatalf("early: uw=%+v appended=%+v released=%v", uw, early.appended, early.released)
	}

	// Claimed after fire time: TimerFired is recorded and the workflow continues.
	late := newFake()
	late.clock = rt.clock.Add(5 * time.Second)
	res, err, uw := run(t, h, late, wf)
	if uw != nil || err != nil || res != 1 || late.appended[0].Kind != TimerFired || late.calls["after"] != 1 {
		t.Fatalf("late: res=%v err=%v uw=%+v appended=%+v", res, err, uw, late.appended)
	}
}

func TestFencedAppendUnwinds(t *testing.T) {
	rt := newFake()
	rt.fenceNext = true
	_, _, uw := run(t, started(), rt, threeSteps)
	if uw == nil || uw.reason != "fenced" {
		t.Fatalf("unwind = %+v, want fenced", uw)
	}
}

func TestBackoffGrowsAndCaps(t *testing.T) {
	p := RetryPolicy{MaxAttempts: 10, Base: 100 * time.Millisecond, Max: time.Second}
	r := rand.New(rand.NewPCG(7, 7))
	for attempt, want := range map[int]time.Duration{1: 100 * time.Millisecond, 2: 200 * time.Millisecond, 3: 400 * time.Millisecond, 4: 800 * time.Millisecond, 5: time.Second, 9: time.Second} {
		for range 50 {
			d := p.Backoff(attempt, r)
			if d < want/2 || d > want {
				t.Fatalf("attempt %d: backoff %v outside [%v, %v]", attempt, d, want/2, want)
			}
		}
	}
}
