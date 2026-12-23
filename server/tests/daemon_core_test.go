package tests

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/qall-project/qall-daemon/server/internal/core"
	"github.com/qall-project/qall-daemon/server/internal/object"
	"github.com/qall-project/qall-daemon/server/internal/runtime"
)

func TestRunTask_BuildsTaskAndWorkerImagesInParallel(t *testing.T) {
	ws := newFakeBlockWorkspace()
	ws.taskPayloads["task-1"] = sampleTaskPayload("python:3.11-slim", "numpy")
	ws.workerPayloads["worker-1"] = sampleWorkerPayload("python:3.11-slim", "qiskit")

	rt := newFakeRuntime()
	rt.buildDelay = 50 * time.Millisecond
	t.Cleanup(rt.finishAll)

	store := newFakeMetaStore()
	daemon, err := core.NewDaemonCore(ws, "/tmp/registry", store, nil, rt)
	if err != nil {
		t.Fatalf("NewDaemonCore failed: %v", err)
	}

	ctx := context.Background()
	if _, err := daemon.CreateResourceAssignment(ctx, "qaas", "task-1", "worker-1", []string{"QPU-SIRIUS"}); err != nil {
		t.Fatalf("CreateResourceAssignment failed: %v", err)
	}

	run, err := daemon.RunTask(ctx, "task-1", "", nil, "wf-run-001", nil)
	if err != nil {
		t.Fatalf("RunTask failed: %v", err)
	}
	if run.Status != object.StatusRunning {
		t.Fatalf("expected StatusRunning, got %s", run.Status)
	}
	if rt.totalBuilds.Load() != 2 {
		t.Fatalf("expected 2 image builds (task + worker), got %d", rt.totalBuilds.Load())
	}
	if rt.maxParallelBuilds.Load() < 2 {
		t.Fatalf("expected task and worker images to build concurrently, maxParallelBuilds=%d", rt.maxParallelBuilds.Load())
	}
}

func TestRunTask_RollsBackWorkerAndStoreOnTaskStartFailure(t *testing.T) {
	ws := newFakeBlockWorkspace()
	ws.taskPayloads["task-1"] = sampleTaskPayload("python:3.11-slim")
	ws.workerPayloads["worker-1"] = sampleWorkerPayload("python:3.11-slim")

	rt := newFakeRuntime()
	rt.startTaskErr = errors.New("docker container create failed")
	store := newFakeMetaStore()

	daemon, err := core.NewDaemonCore(ws, "/tmp/registry", store, nil, rt)
	if err != nil {
		t.Fatalf("NewDaemonCore failed: %v", err)
	}

	ctx := context.Background()
	if _, err := daemon.CreateResourceAssignment(ctx, "qaas", "task-1", "worker-1", nil); err != nil {
		t.Fatalf("CreateResourceAssignment failed: %v", err)
	}

	if _, err := daemon.RunTask(ctx, "task-1", "", nil, "wf-run-002", nil); err == nil {
		t.Fatal("expected error when StartTask fails")
	}

	rt.mu.Lock()
	started := append([]string(nil), rt.startedWorkers...)
	stopped := append([]string(nil), rt.stoppedIDs...)
	rt.mu.Unlock()

	if len(started) != 1 || len(stopped) != 1 || stopped[0] != started[0] {
		t.Fatalf("expected started worker %v to be stopped on rollback, stopped=%v", started, stopped)
	}
	if store.taskCount() != 0 {
		t.Fatalf("expected failed task run to be deleted from store, remaining=%d", store.taskCount())
	}
}

func TestRunTask_MissingPayloadFailsBeforeCreatingTaskRun(t *testing.T) {
	store := newFakeMetaStore()
	rt := newFakeRuntime()
	daemon, err := core.NewDaemonCore(newFakeBlockWorkspace(), "/tmp/registry", store, nil, rt)
	if err != nil {
		t.Fatalf("NewDaemonCore failed: %v", err)
	}

	if _, err := daemon.RunTask(context.Background(), "unknown-task", "", nil, "wf-run-003", nil); err == nil {
		t.Fatal("expected error for missing task payload")
	}
	if store.taskCount() != 0 {
		t.Fatalf("expected no task run persisted on payload resolution failure, got %d", store.taskCount())
	}
	if rt.totalBuilds.Load() != 0 {
		t.Fatalf("expected no image builds on payload resolution failure, got %d", rt.totalBuilds.Load())
	}
}

func TestPrebuildWorkflowImages_DeduplicatesAndBuildsConcurrently(t *testing.T) {
	ws := newFakeBlockWorkspace()
	ws.taskPayloads["t1"] = sampleTaskPayload("python:3.11")
	ws.taskPayloads["t2"] = sampleTaskPayload("python:3.12")
	ws.workerPayloads["w1"] = sampleWorkerPayload("python:3.11", "qiskit")

	rt := newFakeRuntime()
	rt.buildDelay = 40 * time.Millisecond

	daemon, err := core.NewDaemonCore(ws, "/tmp/registry", newFakeMetaStore(), nil, rt)
	if err != nil {
		t.Fatalf("NewDaemonCore failed: %v", err)
	}

	err = daemon.PrebuildWorkflowImages(
		context.Background(),
		[]string{"", "t1", "t1", "t2"},
		[]string{"", "w1", "w1"},
	)
	if err != nil {
		t.Fatalf("PrebuildWorkflowImages failed: %v", err)
	}

	if rt.totalBuilds.Load() != 3 {
		t.Fatalf("expected 3 unique builds (t1, t2, w1), got %d", rt.totalBuilds.Load())
	}
	if rt.maxParallelBuilds.Load() < 2 {
		t.Fatalf("expected parallel execution across workflow images, maxParallelBuilds=%d", rt.maxParallelBuilds.Load())
	}
}

func TestGetTaskStatus_CleansUpSecretFilesWhenDone(t *testing.T) {
	if err := os.MkdirAll(runtime.HostSecretsDir, 0o700); err != nil {
		t.Skipf("cannot create %s in test environment: %v", runtime.HostSecretsDir, err)
	}

	taskRunID := "22222222-2222-2222-2222-222222222222"
	tokenPath := filepath.Join(runtime.HostSecretsDir, taskRunID+".token")
	dlPath := filepath.Join(runtime.HostSecretsDir, taskRunID+".dataloaders.json")

	if err := os.WriteFile(tokenPath, []byte("secret-token"), 0o400); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dlPath, []byte(`{}`), 0o400); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = os.Remove(tokenPath)
		_ = os.Remove(dlPath)
	})

	store := newFakeMetaStore()
	store.tasks[taskRunID] = object.TaskRun{
		Id:          taskRunID,
		ContainerId: "ctr-finished-1234",
		Status:      object.StatusRunning,
	}

	rt := newFakeRuntime()
	rt.statuses["ctr-finished-1234"] = object.StatusDone

	daemon, err := core.NewDaemonCore(newFakeBlockWorkspace(), "/tmp/registry", store, nil, rt)
	if err != nil {
		t.Fatalf("NewDaemonCore failed: %v", err)
	}

	res, err := daemon.GetTaskStatus(context.Background(), taskRunID)
	if err != nil {
		t.Fatalf("GetTaskStatus failed: %v", err)
	}
	if res.Status != object.StatusDone {
		t.Fatalf("expected StatusDone, got %s", res.Status)
	}

	if _, err := os.Stat(tokenPath); !os.IsNotExist(err) {
		t.Errorf("expected token file %s to be deleted upon task completion", tokenPath)
	}
	if _, err := os.Stat(dlPath); !os.IsNotExist(err) {
		t.Errorf("expected dataloaders file %s to be deleted upon task completion", dlPath)
	}
}
