package tests

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/qall-project/qall-daemon/server/internal/core"
	"github.com/qall-project/qall-daemon/server/internal/runtime"
)

func TestVerifyToken(t *testing.T) {
	if err := os.MkdirAll(runtime.HostSecretsDir, 0o700); err != nil {
		t.Skipf("cannot create %s in test environment: %v", runtime.HostSecretsDir, err)
	}

	dcore := &core.DaemonCore{}
	validTaskRunID := "test-verify-token-1234"
	validToken := "super-secret-token"

	tokenPath := filepath.Join(runtime.HostSecretsDir, validTaskRunID+".token")
	if err := os.WriteFile(tokenPath, []byte(validToken), 0o600); err != nil {
		t.Fatalf("failed to write mock token file: %v", err)
	}
	t.Cleanup(func() { _ = os.Remove(tokenPath) })

	tests := []struct {
		name        string
		taskRunID   string
		inputToken  string
		expectError bool
	}{
		{
			name:        "Valid token match",
			taskRunID:   validTaskRunID,
			inputToken:  validToken,
			expectError: false,
		},
		{
			name:        "Invalid token mismatch",
			taskRunID:   validTaskRunID,
			inputToken:  "wrong-token",
			expectError: true,
		},
		{
			name:        "Missing token file (unknown task)",
			taskRunID:   "test-verify-token-unknown",
			inputToken:  "any-token",
			expectError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := dcore.VerifyToken(tt.taskRunID, tt.inputToken)
			if tt.expectError && err == nil {
				t.Errorf("expected an error, got none")
			}
			if !tt.expectError && err != nil {
				t.Errorf("expected no error, got: %v", err)
			}
		})
	}
}
