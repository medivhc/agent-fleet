package config

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestLoadOrCreateAPIToken(t *testing.T) {
	if tok, err := LoadOrCreateAPIToken(""); err != nil || tok != "" {
		t.Fatalf("empty path = %q, %v", tok, err)
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "nested", "api-token")
	tok, err := LoadOrCreateAPIToken(path)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if len(tok) != 64 || strings.TrimSpace(tok) != tok {
		t.Fatalf("generated token len=%d", len(tok))
	}
	if runtime.GOOS != "windows" {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if perm := info.Mode().Perm(); perm != 0o600 {
			t.Fatalf("token mode = %04o, want 0600", perm)
		}
	}
	again, err := LoadOrCreateAPIToken(path)
	if err != nil || again != tok {
		t.Fatalf("reload = %q, %v; want %q", again, err, tok)
	}
}

func TestLoadOrCreateAPITokenRejectsBadFiles(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(path, []byte("  \n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadOrCreateAPIToken(path); err == nil {
		t.Fatal("empty token file accepted")
	}
	if runtime.GOOS != "windows" {
		if err := os.WriteFile(path, []byte("secret\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(path, 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := LoadOrCreateAPIToken(path); err == nil {
			t.Fatal("0644 token file accepted")
		}
	}
}
