// Package platoon is the W-14 adapter that lets platoon act as an upstream
// executor. W-02 only reserves the constructor; status mapping and the
// acceptance-chain bridge are TODO.
package platoon

import "github.com/medivhc/agent-fleet/internal/runtime"

// Adapter wraps a runtime client with platoon-specific mapping.
type Adapter struct {
	client runtime.RuntimeClient
}

// NewAdapter returns an adapter around client.
func NewAdapter(client runtime.RuntimeClient) *Adapter {
	return &Adapter{client: client}
}

// Runtime exposes the wrapped client for the scheduler.
func (a *Adapter) Runtime() runtime.RuntimeClient { return a.client }

// >>> W-14 TODO: map fleet task/attempt states to platoon states and back;
// reuse the platoon acceptance chain instead of re-implementing it here.
