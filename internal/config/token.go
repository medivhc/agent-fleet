package config

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

// LoadOrCreateAPIToken loads the coordinator API bearer token from path. When
// the file does not exist, a fresh 32-byte random token is generated and
// written with 0600 permissions (§3.1/§3.2). An empty path disables API auth
// for loopback development and returns "", nil.
func LoadOrCreateAPIToken(path string) (string, error) {
	if path == "" {
		return "", nil
	}
	if token, err := readAPIToken(path); err == nil {
		return token, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return "", fmt.Errorf("config: create API token directory: %w", err)
	}
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("config: generate API token: %w", err)
	}
	token := hex.EncodeToString(buf)
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if errors.Is(err, os.ErrExist) {
		// Another process won the creation race; read its token instead.
		return readAPIToken(path)
	}
	if err != nil {
		return "", fmt.Errorf("config: create API token file: %w", err)
	}
	if _, werr := f.WriteString(token + "\n"); werr != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return "", fmt.Errorf("config: write API token file: %w", werr)
	}
	if cerr := f.Close(); cerr != nil {
		return "", fmt.Errorf("config: close API token file: %w", cerr)
	}
	if runtime.GOOS != "windows" {
		if err := os.Chmod(path, 0o600); err != nil {
			return "", fmt.Errorf("config: chmod API token file: %w", err)
		}
	}
	return token, nil
}

func readAPIToken(path string) (string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	if runtime.GOOS != "windows" {
		info, serr := os.Stat(path)
		if serr != nil {
			return "", fmt.Errorf("config: stat API token file: %w", serr)
		}
		if perm := info.Mode().Perm(); perm&0o077 != 0 {
			return "", fmt.Errorf("config: API token file %s must be 0600 (is %04o)", path, perm)
		}
	}
	token := strings.TrimSpace(string(raw))
	if token == "" {
		return "", fmt.Errorf("config: API token file %s is empty", path)
	}
	return token, nil
}
