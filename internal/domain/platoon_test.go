package domain

import "testing"

func TestMapPlatoonStatus(t *testing.T) {
	cases := []struct {
		raw       string
		status    PlatoonStatus
		attempt   AttemptState
		task      TaskState
		terminal  bool
		delivered bool
		accepted  bool
	}{
		{"accepted", PlatoonAccepted, AttemptDispatching, TaskQueued, false, false, false},
		{" Running ", PlatoonRunning, AttemptRunning, TaskRunning, false, false, false},
		{"delivered", PlatoonDelivered, AttemptRunning, TaskRunning, false, true, false},
		{"SUCCEEDED", PlatoonSucceeded, AttemptSucceeded, TaskSucceeded, true, true, true},
		{"failed", PlatoonFailed, AttemptFailed, TaskFailed, true, false, false},
		{"cancelled", PlatoonCancelled, AttemptCancelled, TaskCancelled, true, false, false},
	}
	for _, tc := range cases {
		got, err := MapPlatoonStatus(tc.raw)
		if err != nil {
			t.Fatalf("MapPlatoonStatus(%q): %v", tc.raw, err)
		}
		if got.Status != tc.status || got.AttemptState != tc.attempt || got.TaskState != tc.task ||
			got.Terminal != tc.terminal || got.Delivered != tc.delivered || got.Accepted != tc.accepted {
			t.Fatalf("MapPlatoonStatus(%q) = %+v, want status=%s attempt=%s task=%s terminal=%v delivered=%v accepted=%v",
				tc.raw, got, tc.status, tc.attempt, tc.task, tc.terminal, tc.delivered, tc.accepted)
		}
	}

	// delivered means work landed but platoon's acceptance chain (pm/qa) has
	// not finished yet; fleet must not treat it as terminal.
	delivered, err := MapPlatoonStatus("delivered")
	if err != nil {
		t.Fatal(err)
	}
	if delivered.Terminal || delivered.Accepted {
		t.Fatalf("delivered must stay non-terminal and unaccepted: %+v", delivered)
	}

	for _, raw := range []string{"", "  ", "unknown", "rejected"} {
		if _, err := MapPlatoonStatus(raw); err == nil {
			t.Fatalf("MapPlatoonStatus(%q) expected error", raw)
		}
	}
}

func TestFleetTaskToPlatoon(t *testing.T) {
	cases := map[TaskState]PlatoonStatus{
		TaskQueued:        PlatoonAccepted,
		TaskScheduled:     PlatoonAccepted,
		TaskDispatching:   PlatoonAccepted,
		TaskRetryWait:     PlatoonAccepted,
		TaskRunning:       PlatoonRunning,
		TaskAggregating:   PlatoonRunning,
		TaskSucceeded:     PlatoonSucceeded,
		TaskFailed:        PlatoonFailed,
		TaskAwaitingHuman: PlatoonFailed,
		TaskCancelled:     PlatoonCancelled,
	}
	for in, want := range cases {
		if got := FleetTaskToPlatoon(in); got != want {
			t.Fatalf("FleetTaskToPlatoon(%s) = %s, want %s", in, got, want)
		}
	}
}
