package platoon

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

type scriptedResponse struct {
	status int
	body   any
}

// scriptedPlatoon is an httptest platoon with sequenced responses per
// endpoint. The last response repeats once the sequence is exhausted.
func resp(status int, body any) scriptedResponse {
	return scriptedResponse{status: status, body: body}
}

type scriptedPlatoon struct {
	server *httptest.Server
	token  string

	mu              sync.Mutex
	submitResponses []scriptedResponse
	getResponses    []scriptedResponse
	cancelResponses []scriptedResponse
	submitReqs      []SubmitRequest
	getIDs          []string
	cancelIDs       []string
	authHeaders     []string
	submitCalls     int
	getCalls        int
	cancelCalls     int
}

func newScriptedPlatoon(t *testing.T, token string, submit, get, cancel []scriptedResponse) *scriptedPlatoon {
	t.Helper()
	sp := &scriptedPlatoon{
		token:           token,
		submitResponses: submit,
		getResponses:    get,
		cancelResponses: cancel,
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /tasks", func(w http.ResponseWriter, r *http.Request) {
		if !sp.checkAuth(w, r) {
			return
		}
		var req SubmitRequest
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
			writeScripted(w, http.StatusBadRequest, map[string]any{
				"error": map[string]any{"code": "invalid_request", "message": err.Error(), "retryable": false},
			})
			return
		}
		sp.mu.Lock()
		sp.submitReqs = append(sp.submitReqs, req)
		resp := pickScripted(sp.submitResponses, sp.submitCalls)
		sp.submitCalls++
		sp.mu.Unlock()
		writeScripted(w, resp.status, resp.body)
	})
	mux.HandleFunc("GET /tasks/{id}", func(w http.ResponseWriter, r *http.Request) {
		if !sp.checkAuth(w, r) {
			return
		}
		sp.mu.Lock()
		sp.getIDs = append(sp.getIDs, r.PathValue("id"))
		resp := pickScripted(sp.getResponses, sp.getCalls)
		sp.getCalls++
		sp.mu.Unlock()
		writeScripted(w, resp.status, resp.body)
	})
	mux.HandleFunc("POST /tasks/{id}/cancel", func(w http.ResponseWriter, r *http.Request) {
		if !sp.checkAuth(w, r) {
			return
		}
		sp.mu.Lock()
		sp.cancelIDs = append(sp.cancelIDs, r.PathValue("id"))
		resp := pickScripted(sp.cancelResponses, sp.cancelCalls)
		sp.cancelCalls++
		sp.mu.Unlock()
		writeScripted(w, resp.status, resp.body)
	})
	sp.server = httptest.NewServer(mux)
	t.Cleanup(sp.server.Close)
	return sp
}

func (sp *scriptedPlatoon) checkAuth(w http.ResponseWriter, r *http.Request) bool {
	header := r.Header.Get("Authorization")
	sp.mu.Lock()
	sp.authHeaders = append(sp.authHeaders, header)
	sp.mu.Unlock()
	if sp.token != "" && header != "Bearer "+sp.token {
		writeScripted(w, http.StatusUnauthorized, map[string]any{
			"error": map[string]any{"code": "unauthorized", "message": "bad token", "retryable": false},
		})
		return false
	}
	return true
}

func (sp *scriptedPlatoon) counts() (submits, gets, cancels int) {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	return sp.submitCalls, sp.getCalls, sp.cancelCalls
}

func pickScripted(responses []scriptedResponse, call int) scriptedResponse {
	if len(responses) == 0 {
		return scriptedResponse{status: http.StatusInternalServerError, body: map[string]any{
			"error": map[string]any{"code": "internal_error", "message": "no scripted response", "retryable": true},
		}}
	}
	if call >= len(responses) {
		call = len(responses) - 1
	}
	return responses[call]
}

func writeScripted(w http.ResponseWriter, status int, body any) {
	if status == 0 {
		status = http.StatusOK
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	switch v := body.(type) {
	case nil:
	case string:
		_, _ = io.WriteString(w, v)
	case []byte:
		_, _ = w.Write(v)
	default:
		_ = json.NewEncoder(w).Encode(v)
	}
}
