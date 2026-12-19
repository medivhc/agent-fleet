package scheduler

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/medivhc/agent-fleet/internal/domain"
)

// NodeDispatcher routes dispatch/reconcile/cancel calls to a per-node
// Dispatcher, falling back to Default for unlisted nodes. W-21 uses it in
// hybrid mode so the virtual platoon node dispatches through the platoon
// executor while agent-runtime nodes keep using HTTPDispatcher.
type NodeDispatcher struct {
	defaultDispatcher Dispatcher
	byNode            map[domain.NodeID]Dispatcher
}

var _ Dispatcher = (*NodeDispatcher)(nil)

// NewNodeDispatcher copies overrides and returns a node-aware dispatcher.
func NewNodeDispatcher(defaultDispatcher Dispatcher, byNode map[domain.NodeID]Dispatcher) *NodeDispatcher {
	out := make(map[domain.NodeID]Dispatcher, len(byNode))
	for id, d := range byNode {
		if strings.TrimSpace(string(id)) == "" || d == nil {
			continue
		}
		out[id] = d
	}
	return &NodeDispatcher{defaultDispatcher: defaultDispatcher, byNode: out}
}

func (d *NodeDispatcher) forNode(id domain.NodeID) (Dispatcher, error) {
	if d != nil {
		if special, ok := d.byNode[id]; ok && special != nil {
			return special, nil
		}
		if d.defaultDispatcher != nil {
			return d.defaultDispatcher, nil
		}
	}
	return nil, fmt.Errorf("scheduler.NodeDispatcher: no dispatcher configured for node %q", id)
}

// Dispatch selects the dispatcher for the routed node.
func (d *NodeDispatcher) Dispatch(ctx context.Context, t domain.Task, n domain.Node, a domain.Attempt) (domain.Attempt, error) {
	disp, err := d.forNode(n.ID)
	if err != nil {
		return a, err
	}
	return disp.Dispatch(ctx, t, n, a)
}

// Reconcile selects the dispatcher by the attempt's recorded node so a restart
// resumes platoon attempts on the platoon executor and runtime attempts on HTTP.
func (d *NodeDispatcher) Reconcile(ctx context.Context, t domain.Task, a domain.Attempt) (domain.Attempt, error) {
	disp, err := d.forNode(a.NodeID)
	if err != nil {
		return a, err
	}
	return disp.Reconcile(ctx, t, a)
}

// Cancel selects the dispatcher by the attempt's recorded node.
func (d *NodeDispatcher) Cancel(ctx context.Context, a domain.Attempt) error {
	disp, err := d.forNode(a.NodeID)
	if err != nil {
		return err
	}
	return disp.Cancel(ctx, a)
}

// NodeIDs returns the sorted override node IDs (diagnostics/tests).
func (d *NodeDispatcher) NodeIDs() []domain.NodeID {
	if d == nil {
		return nil
	}
	out := make([]domain.NodeID, 0, len(d.byNode))
	for id := range d.byNode {
		out = append(out, id)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}
