package store

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
)

func TestAuditChainAppendListVerifyAndAppendOnly(t *testing.T) {
	ctx := context.Background()
	db := openTemp(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	base := time.Unix(1_700_000_000, 0).UTC()
	taskID := domain.TaskID("tsk_a")
	nodeID := domain.NodeID("node-a")
	events := []AuditEvent{
		{TS: base, Actor: "alice", Action: "task.create", TaskID: &taskID, Detail: json.RawMessage(`{"b":1,"a":2}`)},
		{TS: base.Add(time.Second), Actor: "bob", Action: "node.drain", NodeID: &nodeID, Detail: json.RawMessage(` {"reason":"maint"} `)},
		{TS: base.Add(2 * time.Second), Actor: "system", Action: "task.expired"},
	}
	for i, ev := range events {
		got, err := db.AppendAuditEvent(ctx, ev)
		if err != nil {
			t.Fatalf("AppendAuditEvent[%d]: %v", i, err)
		}
		if got.Seq != int64(i+1) {
			t.Fatalf("seq[%d] = %d", i, got.Seq)
		}
		if i == 0 && got.PrevHash != "" {
			t.Fatalf("genesis prev_hash = %q, want empty", got.PrevHash)
		}
		if i > 0 && got.PrevHash != eventsHash(t, db, int64(i)) {
			t.Fatalf("prev_hash[%d] = %q, want prior hash", i, got.PrevHash)
		}
		if len(got.Hash) != 64 {
			t.Fatalf("hash[%d] = %q", i, got.Hash)
		}
	}

	rows, cursor, err := db.ListAuditEvents(ctx, 0, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 || cursor != 2 {
		t.Fatalf("page1 len=%d cursor=%d", len(rows), cursor)
	}
	if string(rows[0].Detail) != `{"a":2,"b":1}` {
		t.Fatalf("canonical detail = %s", rows[0].Detail)
	}
	if rows[0].TaskID == nil || *rows[0].TaskID != taskID {
		t.Fatalf("task id = %v", rows[0].TaskID)
	}
	rows2, cursor2, err := db.ListAuditEvents(ctx, cursor, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows2) != 1 || rows2[0].Seq != 3 || cursor2 != 3 {
		t.Fatalf("page2 len=%d cursor=%d", len(rows2), cursor2)
	}

	res, err := db.VerifyAuditChain(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !res.OK || res.Events != 3 || res.HeadHash != rows2[0].Hash || res.BrokenSeq != 0 {
		t.Fatalf("verify = %+v", res)
	}

	if _, err := db.write.ExecContext(ctx, `UPDATE audit_events SET actor='mallory' WHERE seq=1`); err == nil {
		t.Fatal("UPDATE audit_events succeeded, want append-only trigger error")
	}
	if _, err := db.write.ExecContext(ctx, `DELETE FROM audit_events WHERE seq=1`); err == nil {
		t.Fatal("DELETE FROM audit_events succeeded, want append-only trigger error")
	}
	// Disable the update guard to simulate out-of-band tampering and prove the
	// hash-chain verifier reports the first broken row.
	if _, err := db.write.ExecContext(ctx, `DROP TRIGGER audit_no_update`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.write.ExecContext(ctx, `UPDATE audit_events SET detail_json='{"tampered":true}' WHERE seq=2`); err != nil {
		t.Fatal(err)
	}
	res, err = db.VerifyAuditChain(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res.OK || res.BrokenSeq != 2 || res.Reason != "hash mismatch" {
		t.Fatalf("tampered verify = %+v", res)
	}
}

func eventsHash(t *testing.T, db *DB, seq int64) string {
	t.Helper()
	var hash string
	if err := db.read.QueryRow(`SELECT hash FROM audit_events WHERE seq = ?`, seq).Scan(&hash); err != nil {
		t.Fatalf("select hash %d: %v", seq, err)
	}
	return hash
}

func TestAuditChainConcurrentAppends(t *testing.T) {
	ctx := context.Background()
	db := openTemp(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	const n = 12
	errCh := make(chan error, n)
	for i := 0; i < n; i++ {
		go func(i int) {
			_, err := db.AppendAuditEvent(ctx, AuditEvent{
				Actor: "worker", Action: "task.retry", Detail: json.RawMessage(`{"n":1}`),
			})
			errCh <- err
		}(i)
	}
	for i := 0; i < n; i++ {
		if err := <-errCh; err != nil {
			t.Fatalf("append: %v", err)
		}
	}
	res, err := db.VerifyAuditChain(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !res.OK || res.Events != n || res.HeadHash == "" {
		t.Fatalf("verify = %+v", res)
	}
}

func TestAuditInvalidDetailRejected(t *testing.T) {
	ctx := context.Background()
	db := openTemp(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := db.AppendAuditEvent(ctx, AuditEvent{Action: "x", Detail: json.RawMessage(`{bad`)}); err == nil {
		t.Fatal("invalid detail accepted")
	}
	if _, err := db.AppendAuditEvent(ctx, AuditEvent{}); err == nil {
		t.Fatal("missing action accepted")
	}
	res, err := db.VerifyAuditChain(ctx)
	if err != nil || !res.OK || res.Events != 0 {
		t.Fatalf("empty verify = %+v err=%v", res, err)
	}
}

func TestCoordinatorLeaseLifecycle(t *testing.T) {
	ctx := context.Background()
	db := openTemp(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1_700_000_000, 0).UTC()
	lease, ok, err := db.AcquireCoordinatorLease(ctx, "owner-a", 30*time.Second, now)
	if err != nil || !ok || lease.Owner != "owner-a" || !lease.ExpiresAt.Equal(now.Add(30*time.Second)) {
		t.Fatalf("acquire = %+v ok=%v err=%v", lease, ok, err)
	}
	cur, ok, err := db.AcquireCoordinatorLease(ctx, "owner-b", 30*time.Second, now.Add(time.Second))
	if err != nil || ok || cur.Owner != "owner-a" {
		t.Fatalf("contended acquire = %+v ok=%v err=%v", cur, ok, err)
	}
	if _, err := db.RenewCoordinatorLease(ctx, "owner-b", 30*time.Second, now.Add(2*time.Second)); !errors.Is(err, domain.ErrLeaseLost) {
		t.Fatalf("other renew err = %v, want ErrLeaseLost", err)
	}
	renewed, err := db.RenewCoordinatorLease(ctx, "owner-a", 30*time.Second, now.Add(2*time.Second))
	if err != nil || !renewed.ExpiresAt.Equal(now.Add(32*time.Second)) {
		t.Fatalf("renew = %+v err=%v", renewed, err)
	}
	if _, err := db.RenewCoordinatorLease(ctx, "owner-a", 30*time.Second, now.Add(40*time.Second)); !errors.Is(err, domain.ErrLeaseLost) {
		t.Fatalf("expired renew err = %v, want ErrLeaseLost", err)
	}
	next, ok, err := db.AcquireCoordinatorLease(ctx, "owner-b", 30*time.Second, now.Add(40*time.Second))
	if err != nil || !ok || next.Owner != "owner-b" {
		t.Fatalf("expired takeover = %+v ok=%v err=%v", next, ok, err)
	}
	if err := db.ReleaseCoordinatorLease(ctx, "owner-a"); err != nil {
		t.Fatal(err)
	}
	if got, ok, err := db.GetCoordinatorLease(ctx); err != nil || !ok || got.Owner != "owner-b" {
		t.Fatalf("lease after stale release = %+v ok=%v err=%v", got, ok, err)
	}
	if err := db.ReleaseCoordinatorLease(ctx, "owner-b"); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := db.GetCoordinatorLease(ctx); err != nil || ok {
		t.Fatalf("lease after release ok=%v err=%v", ok, err)
	}
}
