package saga

import (
	"time"

	"tallyflow/internal/engine"
	"tallyflow/internal/provider"
)

// SlowType is a one-step test workflow whose step takes a set time. Tests
// use it to pause a worker (SIGSTOP) while it is inside a step.
const SlowType = "slow"

// SlowInput sets how long the step takes.
type SlowInput struct {
	StepMS int64 `json:"step_ms"`
}

// RegisterSlow adds the slow workflow. Its step is a provider "authorize"
// call, so the checker counts its effect like any other.
func RegisterSlow(r *engine.Registry, d Deps) {
	engine.Register(r, SlowType, func(c *engine.Context, in SlowInput) (string, error) {
		res, err := engine.Step(c, StepAuthorize, func(a engine.Activity) (provider.Result, error) {
			select {
			case <-time.After(time.Duration(in.StepMS) * time.Millisecond):
			case <-a.Done():
				return provider.Result{}, a.Err()
			}
			return d.Provider.Call(a, a.WorkflowID, "authorize", 1, false)
		})
		return res.Status, err
	})
}
