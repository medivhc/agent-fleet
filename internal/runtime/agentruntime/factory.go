package agentruntime

import (
	"context"
	"fmt"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/runtime"
)

// Factory builds one Client per node from the static configuration. Tokens are
// read by the caller (main/doctor) and handed over in memory; the factory never
// persists or logs them.
type Factory struct {
	options map[domain.NodeID]Options
}

var _ runtime.RuntimeFactory = (*Factory)(nil)

// NewFactory copies the per-node options.
func NewFactory(options map[domain.NodeID]Options) *Factory {
	out := make(map[domain.NodeID]Options, len(options))
	for id, o := range options {
		out[id] = o
	}
	return &Factory{options: out}
}

// ForNode returns a client for n. Unknown nodes fall back to their endpoint so
// discovery-added nodes still get probed without a second config path.
func (f *Factory) ForNode(_ context.Context, n domain.Node) (runtime.RuntimeClient, error) {
	o, ok := f.options[n.ID]
	if !ok {
		o = Options{BaseURL: n.Endpoint}
	}
	if o.BaseURL == "" {
		o.BaseURL = n.Endpoint
	}
	client, err := New(o)
	if err != nil {
		return nil, fmt.Errorf("agentruntime.Factory %s: %w", n.ID, err)
	}
	return client, nil
}
