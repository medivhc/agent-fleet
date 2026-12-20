package maintenance

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/store"
)

type fakeStore struct {
	mu           sync.Mutex
	batch        int
	pruneCalls   int
	idemCalls    int
	archiveCalls int
	checkCalls   int
	checkErr     error
}

func (f *fakeStore) PruneTaskEvents(_ context.Context, _ time.Time, limit int) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pruneCalls++
	if f.pruneCalls == 1 {
		return int64(limit), nil
	}
	if f.pruneCalls == 2 {
		return 1, nil
	}
	return 0, nil
}

func (f *fakeStore) DeleteExpiredIdempotencyKeys(_ context.Context, _ time.Time, limit int) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.idemCalls++
	if f.idemCalls == 1 {
		return int64(limit), nil
	}
	return 0, nil
}

func (f *fakeStore) ArchiveAndDeleteTerminalTasks(_ context.Context, _ time.Time, _ string, limit int) (store.TaskArchiveResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.archiveCalls++
	if f.archiveCalls == 1 {
		return store.TaskArchiveResult{Archived: int64(limit), Deleted: int64(limit), ArchivePath: "/tmp/tasks-1.jsonl"}, nil
	}
	return store.TaskArchiveResult{}, nil
}

func (f *fakeStore) CheckpointWAL(_ context.Context) (store.WALCheckpointResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.checkCalls++
	if f.checkErr != nil {
		return store.WALCheckpointResult{}, f.checkErr
	}
	return store.WALCheckpointResult{LogFrames: 3, Checkpointed: 3}, nil
}

func (f *fakeStore) counts() (int, int, int, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.pruneCalls, f.idemCalls, f.archiveCalls, f.checkCalls
}

func TestRunnerRunOnceBatchesAndReport(t *testing.T) {
	fs := &fakeStore{}
	r := New(fs, Options{
		BatchSize:  2,
		ArchiveDir: t.TempDir(),
		Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	rep, err := r.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if rep.TaskEventsDeleted != 3 || rep.IdempotencyDeleted != 2 || rep.TasksArchived != 2 || rep.TasksDeleted != 2 {
		t.Fatalf("report = %+v", rep)
	}
	if len(rep.ArchiveFiles) != 1 || rep.ArchiveFiles[0] != "/tmp/tasks-1.jsonl" {
		t.Fatalf("archive files = %v", rep.ArchiveFiles)
	}
	if rep.WALCheckpointResult.Checkpointed != 3 {
		t.Fatalf("checkpoint = %+v", rep.WALCheckpointResult)
	}
	p, i, a, c := fs.counts()
	if p != 2 || i != 2 || a != 2 || c != 1 {
		t.Fatalf("calls prune=%d idem=%d archive=%d check=%d", p, i, a, c)
	}
}

func TestRunnerRunOnceContinuesAfterStepError(t *testing.T) {
	fs := &fakeStore{checkErr: errors.New("checkpoint blocked")}
	r := New(fs, Options{
		BatchSize:  2,
		ArchiveDir: t.TempDir(),
		Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	rep, err := r.RunOnce(context.Background())
	if err == nil || err.Error() != "checkpoint blocked" {
		t.Fatalf("err = %v, want checkpoint blocked", err)
	}
	if rep.TaskEventsDeleted != 3 || rep.IdempotencyDeleted != 2 || rep.TasksArchived != 2 {
		t.Fatalf("independent steps did not finish: %+v", rep)
	}
}

func TestRunnerRunPeriodicUntilCancel(t *testing.T) {
	fs := &fakeStore{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	r := New(fs, Options{
		CleanupInterval:          5 * time.Millisecond,
		IdempotencySweepInterval: 5 * time.Millisecond,
		WALCheckpointInterval:    5 * time.Millisecond,
		BatchSize:                2,
		ArchiveDir:               t.TempDir(),
		Logger:                   slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	go func() {
		defer close(done)
		r.Run(ctx)
	}()
	deadline := time.Now().Add(2 * time.Second)
	for {
		p, i, a, c := fs.counts()
		if p > 0 && i > 0 && a > 0 && c > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("periodic run did not tick: prune=%d idem=%d archive=%d check=%d", p, i, a, c)
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not stop after cancel")
	}
}
