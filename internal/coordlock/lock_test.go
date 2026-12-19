package coordlock

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
)

func TestAcquireExcludesAnotherProcess(t *testing.T) {
	if os.Getenv("COORDLOCK_HELPER") == "1" {
		path := os.Getenv("COORDLOCK_PATH")
		l, err := Acquire(path)
		if err == nil {
			_ = l.Release()
			t.Fatalf("Acquire(%s) succeeded while parent held the lock", path)
		}
		if !errors.Is(err, ErrLocked) {
			t.Fatalf("Acquire(%s) error = %v, want ErrLocked", path, err)
		}
		return
	}

	path := filepath.Join(t.TempDir(), "coordinator.lock")
	lock, err := Acquire(path)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if lock.Path() != path {
		t.Fatalf("Path = %q, want %q", lock.Path(), path)
	}
	if runtime.GOOS != "windows" {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatalf("Stat: %v", err)
		}
		if perm := info.Mode().Perm(); perm != 0o600 {
			t.Fatalf("lock mode = %o, want 600", perm)
		}
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestAcquireExcludesAnotherProcess$")
	cmd.Env = append(os.Environ(),
		"COORDLOCK_HELPER=1",
		"COORDLOCK_PATH="+path,
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("helper process failed: %v\n%s", err, out)
	}

	if err := lock.Release(); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if err := lock.Release(); err != nil {
		t.Fatalf("second Release: %v", err)
	}

	again, err := Acquire(path)
	if err != nil {
		t.Fatalf("Acquire after release: %v", err)
	}
	if err := again.Release(); err != nil {
		t.Fatalf("Release again: %v", err)
	}
}

func TestAcquireRequiresPath(t *testing.T) {
	if _, err := Acquire(""); err == nil {
		t.Fatal("Acquire(\"\") succeeded, want error")
	}
}
