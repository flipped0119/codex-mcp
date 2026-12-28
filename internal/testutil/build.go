// Package testutil provides shared helpers to compile test binaries
// (the fake-codex stub and codex-mcp CLI) deterministically inside t.TempDir().
package testutil

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
)

func goBin() string {
	if gr := runtime.GOROOT(); gr != "" {
		cand := filepath.Join(gr, "bin", "go")
		if _, err := os.Stat(cand); err == nil {
			return cand
		}
	}
	return "go"
}

func repoRoot(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("failed to locate testutil source path")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", ".."))
}

// BuildFakeCodex compiles the pure-Go fake-codex stub binary into t.TempDir().
func BuildFakeCodex(t *testing.T) string {
	t.Helper()
	root := repoRoot(t)
	binPath := filepath.Join(t.TempDir(), "fake-codex")
	cmd := exec.Command(goBin(), "build", "-o", binPath, "./internal/testutil/fakecodex")
	cmd.Dir = root
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build fake-codex failed: %v\n%s", err, string(out))
	}
	return binPath
}

// BuildCodexMCPBinary compiles the codex-mcp CLI binary into t.TempDir().
func BuildCodexMCPBinary(t *testing.T) string {
	t.Helper()
	root := repoRoot(t)
	binPath := filepath.Join(t.TempDir(), "codex-mcp")
	cmd := exec.Command(goBin(), "build", "-o", binPath, "./cmd/codex-mcp")
	cmd.Dir = root
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build codex-mcp failed: %v\n%s", err, string(out))
	}
	return binPath
}
