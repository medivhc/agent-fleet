package agentruntime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/runtime"
)

var _ runtime.SessionTransfer = (*Client)(nil)

// ExportSession calls GET /v1/sessions/{id}/export (§10.3). A runtime without
// the endpoint maps to runtime.ErrPhysicalUnsupported so callers can keep the
// logical handoff path.
func (c *Client) ExportSession(ctx context.Context, sessionID string) (runtime.SessionBundle, error) {
	if sessionID == "" {
		return runtime.SessionBundle{}, fmt.Errorf("agentruntime.ExportSession: session id is required")
	}
	req, err := c.request(ctx, http.MethodGet, "/v1/sessions/"+sessionID+"/export", nil)
	if err != nil {
		return runtime.SessionBundle{}, fmt.Errorf("agentruntime.ExportSession: %w", err)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return runtime.SessionBundle{}, fmt.Errorf("agentruntime.ExportSession: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		herr := decodeHTTPError(resp)
		var httpErr *runtime.HTTPError
		if errors.As(herr, &httpErr) && isPhysicalUnsupported(httpErr) {
			return runtime.SessionBundle{}, fmt.Errorf("agentruntime.ExportSession: %w", runtime.ErrPhysicalUnsupported)
		}
		return runtime.SessionBundle{}, fmt.Errorf("agentruntime.ExportSession: %w", herr)
	}
	var bundle runtime.SessionBundle
	if err := json.NewDecoder(resp.Body).Decode(&bundle); err != nil {
		return runtime.SessionBundle{}, fmt.Errorf("agentruntime.ExportSession: decode: %w", err)
	}
	if bundle.Version < 1 {
		return runtime.SessionBundle{}, fmt.Errorf("agentruntime.ExportSession: bundle version %d is invalid", bundle.Version)
	}
	if bundle.Version > runtime.SessionBundleVersion {
		return runtime.SessionBundle{}, fmt.Errorf("agentruntime.ExportSession: bundle version %d is newer than supported %d", bundle.Version, runtime.SessionBundleVersion)
	}
	return bundle, nil
}

// ImportSession calls POST /v1/sessions/import with an Idempotency-Key. The
// runtime owns the atomic import; fleet only records the returned session id.
// Responses may be {"id":...}, {"session":{...}} or a bare session object.
func (c *Client) ImportSession(ctx context.Context, bundle runtime.SessionBundle, idempotencyKey string) (runtime.Session, error) {
	if bundle.Version == 0 {
		bundle.Version = runtime.SessionBundleVersion
	}
	if bundle.Version > runtime.SessionBundleVersion {
		return runtime.Session{}, fmt.Errorf("agentruntime.ImportSession: bundle version %d is newer than supported %d", bundle.Version, runtime.SessionBundleVersion)
	}
	var raw json.RawMessage
	if err := c.doJSON(ctx, http.MethodPost, "/v1/sessions/import", idempotencyKey, bundle, &raw); err != nil {
		var herr *runtime.HTTPError
		if errors.As(err, &herr) && isPhysicalUnsupported(herr) {
			return runtime.Session{}, fmt.Errorf("agentruntime.ImportSession: %w", runtime.ErrPhysicalUnsupported)
		}
		return runtime.Session{}, fmt.Errorf("agentruntime.ImportSession: %w", err)
	}
	var envelope struct {
		ID      string           `json:"id"`
		Session *runtime.Session `json:"session"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return runtime.Session{}, fmt.Errorf("agentruntime.ImportSession: decode: %w", err)
	}
	// The design response is {"id": ...}; keep the bundle's session metadata
	// as the base and overlay whatever the runtime actually returned.
	out := bundle.Session
	out.ID = envelope.ID
	if envelope.Session != nil {
		out = mergeSession(out, *envelope.Session)
	}
	if out.ID == "" {
		var direct runtime.Session
		if err := json.Unmarshal(raw, &direct); err == nil {
			out = mergeSession(out, direct)
		}
	}
	if out.ID == "" {
		return runtime.Session{}, fmt.Errorf("agentruntime.ImportSession: response has no session id")
	}
	return out, nil
}

// mergeSession overlays non-zero fields of over onto base.
func mergeSession(base, over runtime.Session) runtime.Session {
	if over.ID != "" {
		base.ID = over.ID
	}
	if over.Status != "" {
		base.Status = over.Status
	}
	if over.Provider != "" {
		base.Provider = over.Provider
	}
	if over.Model != "" {
		base.Model = over.Model
	}
	if over.Workspace != "" {
		base.Workspace = over.Workspace
	}
	if over.Metadata != nil {
		base.Metadata = over.Metadata
	}
	if over.Usage != (domain.Usage{}) {
		base.Usage = over.Usage
	}
	return base
}

// isPhysicalUnsupported distinguishes "endpoint not implemented" from real
// errors. A 404 is only unsupported when it is not a session lookup miss, and
// explicit not_implemented/unsupported codes always win.
func isPhysicalUnsupported(err *runtime.HTTPError) bool {
	if err == nil {
		return false
	}
	switch err.Code {
	case "not_implemented", "unsupported", "export_unsupported", "import_unsupported", "physical_migration_unsupported":
		return true
	}
	switch err.Status {
	case http.StatusMethodNotAllowed, http.StatusNotImplemented:
		return true
	case http.StatusNotFound:
		switch err.Code {
		case "session_not_found", "turn_not_found", "not_found":
			return false
		}
		// Plain 404 without a runtime envelope: the route does not exist.
		return true
	}
	return false
}
