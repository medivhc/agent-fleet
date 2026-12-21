package domain

import "testing"

func TestCanTransitionLegal(t *testing.T) {
	cases := []struct{ from, to TaskState }{
		{TaskQueued, TaskScheduled},
		{TaskScheduled, TaskDispatching},
		{TaskDispatching, TaskRunning},
		{TaskRunning, TaskAggregating},
		{TaskAggregating, TaskSucceeded},
		{TaskRunning, TaskRetryWait},
		{TaskRetryWait, TaskQueued},
		// W-37 deadline expiry can fail any active task before it reaches a
		// dispatching/running state.
		{TaskScheduled, TaskFailed},
		{TaskRetryWait, TaskFailed},
		{TaskAwaitingHuman, TaskQueued},
		{TaskQueued, TaskCancelled},
		{TaskRunning, TaskCancelled},
		// W-18 migration exhaustion can hold any active task for a human.
		{TaskQueued, TaskAwaitingHuman},
		{TaskRunning, TaskAwaitingHuman},
		{TaskRetryWait, TaskAwaitingHuman},
	}
	for _, tc := range cases {
		if !CanTransition(tc.from, tc.to) {
			t.Errorf("expected %s -> %s to be legal", tc.from, tc.to)
		}
	}
}

func TestCanTransitionIllegal(t *testing.T) {
	cases := []struct{ from, to TaskState }{
		{TaskQueued, TaskRunning},        // must route/dispatch first
		{TaskSucceeded, TaskQueued},      // terminal
		{TaskCancelled, TaskQueued},      // terminal
		{TaskAwaitingHuman, TaskRunning}, // only manual retry -> queued
		{TaskAggregating, TaskDispatching},
		{TaskQueued, TaskQueued}, // no-op is not a transition
	}
	for _, tc := range cases {
		if CanTransition(tc.from, tc.to) {
			t.Errorf("expected %s -> %s to be illegal", tc.from, tc.to)
		}
	}
}

func TestTerminalStates(t *testing.T) {
	for _, s := range []TaskState{TaskSucceeded, TaskFailed, TaskCancelled, TaskAwaitingHuman} {
		if !IsTerminalTaskState(s) {
			t.Errorf("%s should be terminal", s)
		}
	}
	for _, s := range []TaskState{TaskQueued, TaskScheduled, TaskDispatching, TaskRunning, TaskAggregating, TaskRetryWait} {
		if IsTerminalTaskState(s) {
			t.Errorf("%s should not be terminal", s)
		}
	}
}

func TestAttemptTransitions(t *testing.T) {
	if !CanTransitionAttempt(AttemptDispatching, AttemptRunning) {
		t.Fatal("dispatching -> running should be legal")
	}
	if !CanTransitionAttempt(AttemptRunning, AttemptLost) {
		t.Fatal("running -> lost should be legal")
	}
	if CanTransitionAttempt(AttemptSucceeded, AttemptFailed) {
		t.Fatal("terminal attempt must not transition")
	}
}
