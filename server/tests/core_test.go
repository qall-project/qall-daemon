package tests

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"testing"

	"github.com/qall-project/qall-daemon/server/internal/core"
	"github.com/qall-project/qall-daemon/server/internal/object"
)

func TestEngine_RunTask_Validation(t *testing.T) {
	engine, err := core.NewDaemonCore(nil, "/fake/dir", nil, nil, newFakeRuntime())
	if err != nil {
		t.Fatalf("NewDaemonCore failed: %v", err)
	}
	ctx := context.Background()

	if _, err := engine.RunTask(ctx, "", "artifact-hash", nil, "", nil); err == nil || err.Error() != "TaskHash can't be empty" {
		t.Fatalf("expected 'TaskHash can't be empty' error, got: %v", err)
	}

	wantRunIDErr := "WorkflowRunId can't be empty: the daemon scopes each task's shared filesystem (/workdir) per workflow run, so a run identifier is mandatory"
	if _, err := engine.RunTask(ctx, "hash", "artifact-hash", nil, "", nil); err == nil || err.Error() != wantRunIDErr {
		t.Fatalf("expected workflow run id error, got: %v", err)
	}
}

func TestEngine_CreateArtifact(t *testing.T) {
	ctx := context.Background()

	payload := []byte("hello world")
	sum := sha256.Sum256(payload)
	expectedHash := hex.EncodeToString(sum[:])

	tests := []struct {
		name         string
		payload      []byte
		taskRunID    string
		auth         bool
		savedMeta    int
		expectErrMsg string
	}{
		{
			name:         "Empty payload should fail",
			payload:      nil,
			taskRunID:    "task-abc",
			auth:         true,
			expectErrMsg: "artifact payload cannot be empty",
		},
		{
			name:      "Valid payload without auth",
			payload:   payload,
			taskRunID: "task-def",
			auth:      false,
			savedMeta: 0,
		},
		{
			name:      "Valid payload with auth",
			payload:   payload,
			taskRunID: "task-ghi",
			auth:      true,
			savedMeta: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockBS := newFakeBlockStore()
			mockMeta := newFakeMetaStore()
			engine, err := core.NewDaemonCore(nil, "", mockMeta, mockBS, newFakeRuntime())
			if err != nil {
				t.Fatalf("NewDaemonCore failed: %v", err)
			}

			artifact, err := engine.CreateArtifact(ctx, object.CreateArtifactRequest{
				Payload:   tt.payload,
				TaskRunId: tt.taskRunID,
			}, tt.auth)

			if tt.expectErrMsg != "" {
				if err == nil || err.Error() != tt.expectErrMsg {
					t.Errorf("expected error %q, got: %v", tt.expectErrMsg, err)
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if artifact.Hash != expectedHash {
				t.Errorf("expected hash %s, got %s", expectedHash, artifact.Hash)
			}
			if !bytes.Equal(mockBS.blocks[expectedHash], tt.payload) {
				t.Errorf("payload not saved correctly to block store")
			}
			if len(mockMeta.savedMetas) != tt.savedMeta {
				t.Fatalf("expected %d metadata entries, got %d", tt.savedMeta, len(mockMeta.savedMetas))
			}
			if tt.savedMeta >= 1 && mockMeta.savedMetas[0].TaskRunID != tt.taskRunID {
				t.Errorf("expected metadata linked to %q, got %q", tt.taskRunID, mockMeta.savedMetas[0].TaskRunID)
			}
		})
	}
}

func TestEngine_GetArtifact(t *testing.T) {
	mockBS := newFakeBlockStore()
	engine, err := core.NewDaemonCore(nil, "", nil, mockBS, newFakeRuntime())
	if err != nil {
		t.Fatalf("NewDaemonCore failed: %v", err)
	}

	ctx := context.Background()
	data := []byte("artifact data")
	mockBS.blocks["some-hash"] = data

	if _, err := engine.GetArtifact(ctx, ""); err == nil || err.Error() != "artifact hash cannot be empty" {
		t.Fatalf("expected 'artifact hash cannot be empty', got: %v", err)
	}

	retrieved, err := engine.GetArtifact(ctx, "some-hash")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !bytes.Equal(retrieved, data) {
		t.Errorf("expected %q, got %q", data, retrieved)
	}
}

func TestEngine_ListArtifacts(t *testing.T) {
	mockMeta := newFakeMetaStore()
	mockMeta.listMetas = []object.ArtifactMeta{
		{Hash: "hash-1", TaskRunID: "task-abc"},
		{Hash: "hash-2", TaskRunID: "task-abc"},
	}

	engine, err := core.NewDaemonCore(nil, "", mockMeta, nil, newFakeRuntime())
	if err != nil {
		t.Fatalf("NewDaemonCore failed: %v", err)
	}

	ctx := context.Background()

	if _, err := engine.ListArtifacts(ctx, ""); err == nil || err.Error() != "task run ID cannot be empty" {
		t.Fatalf("expected 'task run ID cannot be empty', got: %v", err)
	}

	artifacts, err := engine.ListArtifacts(ctx, "task-abc")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(artifacts) != 2 || artifacts[0].Hash != "hash-1" || artifacts[1].Hash != "hash-2" {
		t.Fatalf("unexpected artifacts: %+v", artifacts)
	}

	empty, err := engine.ListArtifacts(ctx, "task-def")
	if err != nil || len(empty) != 0 {
		t.Fatalf("expected 0 artifacts for task-def, got %v (err=%v)", empty, err)
	}
}
