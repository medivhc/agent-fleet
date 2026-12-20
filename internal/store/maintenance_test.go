package store

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
)

func TestCheckIntegrityCheckpointAndBackup(t *testing.T) {
	ctx := context.Background()
	db := openTemp(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	base := time.UnixMilli(1_700_000_000_000).UTC()
	if _, _, err := db.CreateTask(ctx, sampleTask("tsk_backup", base), domain.IdempotencyRecord{}); err != nil {
		t.Fatal(err)
	}
	if err := db.CheckIntegrity(ctx, true); err != nil {
		t.Fatalf("quick integrity check: %v", err)
	}
	if err := db.CheckIntegrity(ctx, false); err != nil {
		t.Fatalf("full integrity check: %v", err)
	}
	if _, err := db.CheckpointWAL(ctx); err != nil {
		t.Fatalf("CheckpointWAL: %v", err)
	}

	dest := filepath.Join(t.TempDir(), "nested", "backup.db")
	if err := db.Backup(ctx, dest); err != nil {
		t.Fatalf("Backup: %v", err)
	}
	if runtime.GOOS != "windows" {
		info, err := os.Stat(dest)
		if err != nil {
			t.Fatal(err)
		}
		if perm := info.Mode().Perm(); perm != 0o600 {
			t.Fatalf("backup mode = %o, want 600", perm)
		}
	}
	if err := db.Backup(ctx, dest); err == nil {
		t.Fatal("expected existing backup destination to be refused")
	}

	backup, err := Open(ctx, dest)
	if err != nil {
		t.Fatalf("open backup: %v", err)
	}
	defer backup.Close()
	got, err := backup.GetTask(ctx, "tsk_backup")
	if err != nil {
		t.Fatalf("backup missing task: %v", err)
	}
	if got.ID != "tsk_backup" || got.Goal == "" {
		t.Fatalf("backup task = %+v", got)
	}
	if err := backup.CheckIntegrity(ctx, true); err != nil {
		t.Fatalf("backup integrity: %v", err)
	}
}

func TestPruneTaskEventsAndIdempotencyKeys(t *testing.T) {
	ctx := context.Background()
	db := openTemp(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	base := time.UnixMilli(1_700_000_000_000).UTC()
	if _, _, err := db.CreateTask(ctx, sampleTask("tsk_prune", base), domain.IdempotencyRecord{}); err != nil {
		t.Fatal(err)
	}
	for i, at := range []time.Time{base.Add(time.Second), base.Add(2 * time.Minute)} {
		if _, err := db.AppendTaskEvent(ctx, domain.TaskEvent{
			TaskID: "tsk_prune", Type: domain.EventTaskProgress,
			Payload: json.RawMessage(`{"n":` + string(rune('1'+i)) + `}`), CreatedAt: at,
		}); err != nil {
			t.Fatal(err)
		}
	}
	for _, key := range []string{"old-1", "old-2"} {
		if err := db.PutIdempotency(ctx, domain.IdempotencyRecord{
			Scope: "s", Key: key, RequestHash: "h", Status: 201, ResponseJSON: []byte(`{}`),
			CreatedAt: base, ExpiresAt: base.Add(time.Hour),
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.PutIdempotency(ctx, domain.IdempotencyRecord{
		Scope: "s", Key: "fresh", RequestHash: "h", Status: 201, ResponseJSON: []byte(`{}`),
		CreatedAt: base.Add(10 * time.Second), ExpiresAt: base.Add(24 * time.Hour),
	}); err != nil {
		t.Fatal(err)
	}

	now := base.Add(2 * time.Hour)
	for i, want := range []int64{1, 1, 0} {
		n, err := db.DeleteExpiredIdempotencyKeys(ctx, now, 1)
		if err != nil {
			t.Fatal(err)
		}
		if n != want {
			t.Fatalf("expired batch %d deleted %d, want %d", i, n, want)
		}
	}
	if _, err := db.GetIdempotency(ctx, "s", "fresh"); err != nil {
		t.Fatalf("fresh idempotency key removed: %v", err)
	}
	if _, err := db.GetIdempotency(ctx, "s", "old-1"); err == nil {
		t.Fatal("expired idempotency key was not removed")
	}

	cutoff := base.Add(90 * time.Second)
	for i, want := range []int64{1, 1, 0} {
		n, err := db.PruneTaskEvents(ctx, cutoff, 1)
		if err != nil {
			t.Fatal(err)
		}
		if n != want {
			t.Fatalf("event batch %d deleted %d, want %d", i, n, want)
		}
	}
	events, last, err := db.ListTaskEvents(ctx, "tsk_prune", 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 || events[0].Seq != 3 || last != 3 || events[0].Type != domain.EventTaskProgress {
		t.Fatalf("remaining events = %+v last=%d", events, last)
	}
}

func TestTaskEventPrunedThroughSeqAndSequenceContinuity(t *testing.T) {
	ctx := context.Background()
	db := openTemp(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	base := time.UnixMilli(1_700_000_000_000).UTC()
	if _, _, err := db.CreateTask(ctx, sampleTask("tsk_floor", base), domain.IdempotencyRecord{}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := db.CreateTask(ctx, sampleTask("tsk_other", base.Add(time.Hour)), domain.IdempotencyRecord{}); err != nil {
		t.Fatal(err)
	}
	for i, at := range []time.Time{base.Add(time.Minute), base.Add(2 * time.Minute)} {
		if _, err := db.AppendTaskEvent(ctx, domain.TaskEvent{
			TaskID: "tsk_floor", Type: domain.EventTaskProgress,
			Payload: json.RawMessage(`{"n":` + string(rune('1'+i)) + `}`), CreatedAt: at,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if seq, err := db.TaskEventPrunedThroughSeq(ctx, "tsk_floor"); err != nil || seq != 0 {
		t.Fatalf("fresh watermark = %d, %v; want 0", seq, err)
	}

	// Prune only the task.created event (seq 1).
	if n, err := db.PruneTaskEvents(ctx, base.Add(30*time.Second), 1); err != nil || n != 1 {
		t.Fatalf("first prune = %d, %v; want 1", n, err)
	}
	if seq, err := db.TaskEventPrunedThroughSeq(ctx, "tsk_floor"); err != nil || seq != 1 {
		t.Fatalf("watermark after seq1 prune = %d, %v; want 1", seq, err)
	}
	events, _, err := db.ListTaskEvents(ctx, "tsk_floor", 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 2 || events[0].Seq != 2 || events[1].Seq != 3 {
		t.Fatalf("remaining events after first prune = %+v", events)
	}
	seq, err := db.AppendTaskEvent(ctx, domain.TaskEvent{
		TaskID: "tsk_floor", Type: domain.EventTaskProgress, CreatedAt: base.Add(3 * time.Minute),
	})
	if err != nil || seq != 4 {
		t.Fatalf("append after partial prune = %d, %v; want 4", seq, err)
	}

	// Prune the whole remaining history; the next seq must still advance past
	// the watermark instead of restarting at 1.
	if n, err := db.PruneTaskEvents(ctx, base.Add(10*time.Minute), 10); err != nil || n != 3 {
		t.Fatalf("second prune = %d, %v; want 3", n, err)
	}
	if seq, err := db.TaskEventPrunedThroughSeq(ctx, "tsk_floor"); err != nil || seq != 4 {
		t.Fatalf("watermark after full prune = %d, %v; want 4", seq, err)
	}
	events, _, err = db.ListTaskEvents(ctx, "tsk_floor", 0, 10)
	if err != nil || len(events) != 0 {
		t.Fatalf("remaining events after full prune = %+v, %v", events, err)
	}
	seq, err = db.AppendTaskEvent(ctx, domain.TaskEvent{
		TaskID: "tsk_floor", Type: domain.EventTaskProgress, CreatedAt: base.Add(11 * time.Minute),
	})
	if err != nil || seq != 5 {
		t.Fatalf("append after full prune = %d, %v; want 5", seq, err)
	}

	// The other task's event was younger than the cutoffs and stays untouched.
	if seq, err := db.TaskEventPrunedThroughSeq(ctx, "tsk_other"); err != nil || seq != 0 {
		t.Fatalf("other watermark = %d, %v; want 0", seq, err)
	}
	otherEvents, _, err := db.ListTaskEvents(ctx, "tsk_other", 0, 10)
	if err != nil || len(otherEvents) != 1 || otherEvents[0].Seq != 1 {
		t.Fatalf("other events = %+v, %v", otherEvents, err)
	}

	// Deleting the task cascades its watermark row away.
	if _, err := db.write.ExecContext(ctx, `DELETE FROM tasks WHERE id = ?`, "tsk_floor"); err != nil {
		t.Fatal(err)
	}
	var states int
	if err := db.write.QueryRowContext(ctx,
		`SELECT COUNT(1) FROM task_event_state WHERE task_id = ?`, "tsk_floor").Scan(&states); err != nil {
		t.Fatal(err)
	}
	if states != 0 {
		t.Fatalf("task_event_state rows after task delete = %d, want 0", states)
	}
}

func TestArchiveAndDeleteTerminalTasks(t *testing.T) {
	ctx := context.Background()
	db := openTemp(t)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	base := time.UnixMilli(1_700_000_000_000).UTC().Truncate(time.Millisecond)
	if err := db.UpsertNode(ctx, domain.Node{
		ID: "node-a", Endpoint: "http://node-a.internal:7419", Status: domain.NodeHealthy,
		MaxConcurrent: 1, Weight: 1, LastHeartbeat: base, RegisteredAt: base, UpdatedAt: base, TokenRef: "node-a",
	}); err != nil {
		t.Fatal(err)
	}

	mk := func(id domain.TaskID, at time.Time) {
		t.Helper()
		if _, _, err := db.CreateTask(ctx, sampleTask(id, at), domain.IdempotencyRecord{}); err != nil {
			t.Fatal(err)
		}
	}
	mk("tsk_done", base)
	mk("tsk_failed", base)
	mk("tsk_cancel", base)
	mk("tsk_parent", base)
	mk("tsk_child", base)
	mk("tsk_recent", base.Add(10*24*time.Hour))
	mk("tsk_queued", base)

	finish := func(id domain.TaskID, state domain.TaskState, finished time.Time) {
		t.Helper()
		if _, err := db.write.ExecContext(ctx, `
UPDATE tasks SET state = ?, finished_at = ?, updated_at = ? WHERE id = ?`,
			string(state), millis(finished), millis(finished), string(id)); err != nil {
			t.Fatal(err)
		}
	}
	finish("tsk_done", domain.TaskSucceeded, base.Add(time.Minute))
	finish("tsk_failed", domain.TaskFailed, base.Add(time.Minute))
	finish("tsk_cancel", domain.TaskCancelled, base.Add(time.Minute))
	finish("tsk_parent", domain.TaskFailed, base.Add(time.Minute))
	finish("tsk_recent", domain.TaskSucceeded, base.Add(10*24*time.Hour))
	if _, err := db.write.ExecContext(ctx, `UPDATE tasks SET parent_id = ? WHERE id = ?`, "tsk_parent", "tsk_child"); err != nil {
		t.Fatal(err)
	}

	if err := db.CreateAttempt(ctx, domain.Attempt{
		ID: "att_done", TaskID: "tsk_done", Number: 1, NodeID: "node-a",
		State: domain.AttemptSucceeded, IdempotencyKey: "tsk_done:1",
		CreatedAt: base, UpdatedAt: base,
	}); err != nil {
		t.Fatal(err)
	}
	completed := base.Add(time.Minute)
	if err := db.CreateMigration(ctx, domain.Migration{
		ID: "mig_done", TaskID: "tsk_done", FromNode: "node-a", ToNode: "node-a",
		Mode: domain.MigrationLogical, State: domain.MigrationCompleted,
		CreatedAt: base, UpdatedAt: base, CompletedAt: &completed,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.write.ExecContext(ctx, `
INSERT INTO artifacts (id, task_id, attempt_id, kind, uri, sha256, size, verified, metadata_json, created_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		"art_done", "tsk_done", "att_done", "file", "file:///tmp/out.txt", "abc", 12, 1, `{"m":1}`, millis(base)); err != nil {
		t.Fatal(err)
	}

	archiveDir := filepath.Join(t.TempDir(), "archive")
	cutoff := base.Add(5 * 24 * time.Hour)
	res, err := db.ArchiveAndDeleteTerminalTasks(ctx, cutoff, archiveDir, 1000)
	if err != nil {
		t.Fatalf("ArchiveAndDeleteTerminalTasks: %v", err)
	}
	if res.Archived != 3 || res.Deleted != 3 || res.ArchivePath == "" {
		t.Fatalf("archive result = %+v, want 3 archived/deleted", res)
	}
	info, err := os.Stat(res.ArchivePath)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("archive mode = %o, want 600", info.Mode().Perm())
	}

	f, err := os.Open(res.ArchivePath)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var lines []ArchivedTask
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for sc.Scan() {
		var line ArchivedTask
		if err := json.Unmarshal(sc.Bytes(), &line); err != nil {
			t.Fatalf("archive line decode: %v", err)
		}
		lines = append(lines, line)
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	if len(lines) != 3 {
		t.Fatalf("archive lines = %d, want 3", len(lines))
	}
	archivedIDs := map[domain.TaskID]bool{}
	for _, line := range lines {
		archivedIDs[line.Task.ID] = true
		if line.Task.ID == "tsk_done" {
			if len(line.Attempts) != 1 || len(line.Events) == 0 || len(line.Migrations) != 1 || len(line.Artifacts) != 1 {
				t.Fatalf("tsk_done archive = %+v", line)
			}
			if line.Attempts[0].ID != "att_done" || line.Migrations[0].ID != "mig_done" || line.Artifacts[0].ID != "art_done" {
				t.Fatalf("tsk_done children mismatch: %+v", line)
			}
		}
	}
	for _, id := range []domain.TaskID{"tsk_done", "tsk_failed", "tsk_cancel"} {
		if !archivedIDs[id] {
			t.Fatalf("archive missing %s", id)
		}
		if _, err := db.GetTask(ctx, id); err == nil {
			t.Fatalf("archived task %s still exists", id)
		}
	}
	for _, id := range []domain.TaskID{"tsk_parent", "tsk_child", "tsk_recent", "tsk_queued"} {
		if _, err := db.GetTask(ctx, id); err != nil {
			t.Fatalf("retained task %s missing: %v", id, err)
		}
	}
	var childParent string
	if err := db.read.QueryRowContext(ctx, `SELECT parent_id FROM tasks WHERE id = 'tsk_child'`).Scan(&childParent); err != nil {
		t.Fatal(err)
	}
	if childParent != "tsk_parent" {
		t.Fatalf("active child parent = %q, want tsk_parent", childParent)
	}
	for _, table := range []string{"task_attempts", "task_events", "session_migrations", "artifacts"} {
		var count int
		if err := db.read.QueryRowContext(ctx, `SELECT COUNT(1) FROM `+table+` WHERE task_id = 'tsk_done'`).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != 0 {
			t.Fatalf("%s retains %d rows for archived task", table, count)
		}
	}

	// A second pass has nothing left to archive.
	again, err := db.ArchiveAndDeleteTerminalTasks(ctx, cutoff, archiveDir, 1000)
	if err != nil {
		t.Fatal(err)
	}
	if again.Archived != 0 || again.Deleted != 0 || again.ArchivePath != "" {
		t.Fatalf("second archive = %+v, want empty", again)
	}
}
