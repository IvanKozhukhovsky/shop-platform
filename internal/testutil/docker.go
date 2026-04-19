package testutil

import (
	"os/exec"
	"testing"
)

// SkipWithoutDocker skips the test when the Docker CLI or daemon is unavailable.
func SkipWithoutDocker(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("docker"); err != nil {
		t.Skip("docker not in PATH; skipping testcontainers test")
	}
	cmd := exec.Command("docker", "info")
	if err := cmd.Run(); err != nil {
		t.Skipf("docker daemon not available: %v", err)
	}
}
