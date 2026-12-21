package domain

// TaskTransitions is the authoritative task transition table from §5.2.
// "Any non-terminal -> cancelled" is folded into CanTransition.
var TaskTransitions = map[TaskState][]TaskState{
	TaskQueued:        {TaskScheduled, TaskFailed, TaskAwaitingHuman, TaskCancelled},
	TaskScheduled:     {TaskDispatching, TaskRetryWait, TaskFailed, TaskAwaitingHuman, TaskCancelled},
	TaskDispatching:   {TaskRunning, TaskRetryWait, TaskFailed, TaskAwaitingHuman, TaskCancelled},
	TaskRunning:       {TaskAggregating, TaskRetryWait, TaskFailed, TaskAwaitingHuman, TaskCancelled},
	TaskAggregating:   {TaskSucceeded, TaskFailed, TaskAwaitingHuman, TaskCancelled},
	TaskRetryWait:     {TaskQueued, TaskFailed, TaskAwaitingHuman, TaskCancelled},
	TaskAwaitingHuman: {TaskQueued},
}

// AttemptTransitions is the authoritative attempt transition table.
var AttemptTransitions = map[AttemptState][]AttemptState{
	AttemptDispatching: {AttemptRunning, AttemptSucceeded, AttemptFailed, AttemptCancelled, AttemptLost},
	AttemptRunning:     {AttemptSucceeded, AttemptFailed, AttemptCancelled, AttemptLost},
}

// IsTerminalTaskState reports whether a task state is terminal. awaiting_human
// is terminal for automatic transitions but may be manually retried.
func IsTerminalTaskState(s TaskState) bool {
	switch s {
	case TaskSucceeded, TaskFailed, TaskCancelled, TaskAwaitingHuman:
		return true
	default:
		return false
	}
}

// IsTerminalAttemptState reports whether an attempt can no longer transition.
func IsTerminalAttemptState(s AttemptState) bool {
	switch s {
	case AttemptSucceeded, AttemptFailed, AttemptCancelled, AttemptLost:
		return true
	default:
		return false
	}
}

// CanTransition reports whether from -> to is legal. The table is deliberately
// explicit so W-11 can test it and the store can reject illegal writes.
func CanTransition(from, to TaskState) bool {
	if from == to {
		return false
	}
	// awaiting_human is terminal for automatic transitions but may be manually
	// retried: the only legal edge is back to queued.
	if from == TaskAwaitingHuman {
		return to == TaskQueued
	}
	if IsTerminalTaskState(from) {
		return false
	}
	if to == TaskCancelled {
		return true
	}
	for _, allowed := range TaskTransitions[from] {
		if allowed == to {
			return true
		}
	}
	return false
}

// CanTransitionAttempt reports whether from -> to is legal for an attempt.
func CanTransitionAttempt(from, to AttemptState) bool {
	if from == to || IsTerminalAttemptState(from) {
		return false
	}
	for _, allowed := range AttemptTransitions[from] {
		if allowed == to {
			return true
		}
	}
	return false
}
