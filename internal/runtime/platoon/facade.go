package platoon

import (
	"encoding/json"

	"github.com/medivhc/agent-fleet/internal/domain"
)

// FleetSnapshot projects a fleet task into the reduced platoon-facing
// snapshot (§12.8). It carries only id, platoon state vocabulary, result and
// error: fleet attempts, nodes, leases, sessions and routing details never
// leave the control plane through this path.
func FleetSnapshot(t domain.Task) TaskSnapshot {
	snap := TaskSnapshot{
		ID:     string(t.ID),
		Status: string(domain.FleetTaskToPlatoon(t.State)),
	}
	if !t.UpdatedAt.IsZero() {
		updated := t.UpdatedAt.UTC()
		snap.UpdatedAt = &updated
	}
	if t.Result != nil {
		result := &Result{
			Status:    t.Result.Status,
			Summary:   t.Result.Summary,
			Output:    append(json.RawMessage(nil), t.Result.Output...),
			Artifacts: append([]domain.ArtifactRef(nil), t.Result.Artifacts...),
			Usage:     t.Result.Usage,
		}
		if !t.Result.FinishedAt.IsZero() {
			finished := t.Result.FinishedAt.UTC()
			result.FinishedAt = &finished
		}
		snap.Result = result
	}
	if t.LastError != nil {
		snap.Error = &SnapshotError{
			Code:      t.LastError.Code,
			Message:   t.LastError.Message,
			Retryable: t.LastError.Retryable,
		}
	} else if snap.Status == string(domain.PlatoonFailed) {
		code := "task_failed"
		message := t.StateReason
		if t.State == domain.TaskAwaitingHuman {
			code = "awaiting_human"
			if message == "" {
				message = "task is awaiting human input"
			}
		}
		if message == "" {
			message = "task failed"
		}
		snap.Error = &SnapshotError{Code: code, Message: message}
	}
	return snap
}
