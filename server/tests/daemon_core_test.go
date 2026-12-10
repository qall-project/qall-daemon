package tests

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	builderobj "github.com/qall-project/qall-builder/pkg/object"
	"github.com/qall-project/qall-daemon/server/internal/core"
	"github.com/qall-project/qall-daemon/server/internal/object"
	"github.com/qall-project/qall-daemon/server/internal/runtime"
)

type memoryBlockRegistry struct {
	blocks map[string][]byte
}

func (m *memoryBlockRegistry) GetBlock(_ context.Context, hash string) ([]byte, error) {
	b, ok := m.blocks[hash]
	if !ok {
		return nil, fmt.Errorf("block %s not found", hash)
	}
	return b, nil
}

type memoryTaskStore struct {
	mu    sync.Mutex
	seq   int
	tasks map[string]object.TaskRun
}

func newMemoryTaskStore() *memoryTaskStore {
	return &memoryTaskStore{tasks: make(map[string]object.TaskRun)}
}

func (s *memoryTaskStore) CreateTaskRun(_ context.Context, tr object.TaskRun) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq++
	id := fmt.Sprintf("11111111-1111-1111-1111-%012d", s.seq)
	tr.Id = id
	s.tasks[id] = tr
	return id, nil
}

func (s *memoryTaskStore) GetTaskRun(_ context.Context, id string) (object.TaskRun, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	tr, ok := s.tasks[id]
	if !ok {
		return object.TaskRun{}, fmt.Errorf("task run %s not found", id)
	}
	return tr, nil
}

func (s *memoryTaskStore) UpdateTaskRun(_ context.Context, tr object.TaskRun) (object.TaskRun, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tasks[tr.Id] = tr
	return tr, nil
}

func (s *memoryTaskStore) DeleteTaskRun(_ context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.tasks, id)
	return nil
}

type fakeContainerRuntime struct {
	buildDelay        time.Duration
	activeBuilds      atomic.Int32
	maxParallelBuilds atomic.Int32
	totalBuilds       atomic.Int32

	startTaskErr   error
	startedWorkers []string
	stoppedIDs     []string
	statuses       map[string]object.RuntimeStatus
	mu             sync.Mutex
}

func newFakeRuntime() *fakeContainerRuntime {
	return &fakeContainerRuntime{
		statuses: make(map[string]object.RuntimeStatus),
	}
}

func (f *fakeContainerRuntime) CreateImage(ctx context.Context, targetImageName string, _ builderobj.BuildPayload) (string, error) {
	f.totalBuilds.Add(1)
	cur := f.activeBuilds.Add(1)
	for {
		prev := f.maxParallelBuilds.Load()
		if cur <= prev || f.maxParallelBuilds.CompareAndSwap(prev, cur) {
			break
		}
	}
	defer f.activeBuilds.Add(-1)

	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case <-time.After(f.buildDelay):
	}
	return targetImageName + ":deadbeef01020304", nil
}

func (f *fakeContainerRuntime) StartTask(_ context.Context, _ string, args object.TaskRuntimeArgs) (string, error) {
	if f.startTaskErr != nil {
		return "", f.startTaskErr
	}
	id := "task-ctr-" + args.TaskRunId[:8]
	f.mu.Lock()
	f.statuses[id] = object.StatusRunning
	f.mu.Unlock()
	return id, nil
}

func (f *fakeContainerRuntime) StartWorker(_ context.Context, _ string, args object.WorkerRuntimeArgs) (string, error) {
	id := "worker-ctr-" + args.WorkerRunId[:8]
	f.mu.Lock()
	f.startedWorkers = append(f.startedWorkers, id)
	f.statuses[id] = object.StatusRunning
	f.mu.Unlock()
	return id, nil
}

func (f *fakeContainerRuntime) GetStatus(_ context.Context, containerID string) (object.RuntimeStatus, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	st, ok := f.statuses[containerID]
	if !ok {
		return object.StatusUnknown, nil
	}
	return st, nil
}

func (f *fakeContainerRuntime) Stop(_ context.Context, containerID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.stoppedIDs = append(f.stoppedIDs, containerID)
	f.statuses[containerID] = object.StatusDone
	return nil
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestRunTask_BuildsTaskAndWorkerImagesInParallel(t *testing.T) {
	reg := &memoryBlockRegistry{
		blocks: map[string][]byte{
			"task-hash-1": mustJSON(t, object.TaskPayload{
				Image:        "python:3.11-slim",
				Requirements: []string{"numpy"},
			}),
			"worker-hash-1": mustJSON(t, object.TaskPayload{
				Image:        "python:3.11-slim",
				Requirements: []string{"qiskit"},
			}),
		},
	}

	rt := newFakeRuntime()
	rt.buildDelay = 50 * time.Millisecond
	store := newMemoryTaskStore()

	daemon := core.NewDaemonCore(rt, reg, store, "/tmp/registry", map[string]object.ResourceAssignment{
		"task-hash-1": {
			ResourceProvider: "qaas",
			ResourceNames:    []string{"QPU-SIRIUS"},
			WorkerHash:       "worker-hash-1",
		},
	})

	run, err := daemon.RunTask(context.Background(), "task-hash-1", "", nil, "wf-run-001", nil)
	if err != nil {
		t.Fatalf("RunTask failed: %v", err)
	}
	if run.Status != object.StatusRunning {
		t.Fatalf("expected running status, got %s", run.Status)
	}
	if rt.totalBuilds.Load() != 2 {
		t.Fatalf("expected 2 image builds (task + worker), got %d", rt.totalBuilds.Load())
	}
	if rt.maxParallelBuilds.Load() < 2 {
		t.Fatalf("expected task and worker images to build concurrently, maxParallelBuilds=%d", rt.maxParallelBuilds.Load())
	}
}

func TestRunTask_RollsBackWorkerAndStoreOnTaskStartFailure(t *testing.T) {
	reg := &memoryBlockRegistry{
		blocks: map[string][]byte{
			"task-hash-1":   mustJSON(t, object.TaskPayload{Image: "python:3.11-slim"}),
			"worker-hash-1": mustJSON(t, object.TaskPayload{Image: "python:3.11-slim"}),
		},
	}

	rt := newFakeRuntime()
	rt.startTaskErr = errors.New("docker container create failed")
	store := newMemoryTaskStore()

	daemon := core.NewDaemonCore(rt, reg, store, "/tmp/registry", map[string]object.ResourceAssignment{
		"task-hash-1": {
			ResourceProvider: "qaas",
			WorkerHash:       "worker-hash-1",
		},
	})

	_, err := daemon.RunTask(context.Background(), "task-hash-1", "", nil, "wf-run-002", nil)
	if err == nil {
		t.Fatal("expected error when StartTask fails")
	}

	if len(rt.startedWorkers) != 1 || len(rt.stoppedIDs) != 1 || rt.stoppedIDs[0] != rt.startedWorkers[0] {
		t.Fatalf("expected started worker %v to be stopped on rollback, stopped=%v", rt.startedWorkers, rt.stoppedIDs)
	}
	if len(store.tasks) != 0 {
		t.Fatalf("expected failed task run to be deleted from store, remaining=%d", len(store.tasks))
	}
}

func TestPrebuildWorkflowImages_DeduplicatesAndBuildsConcurrently_2(t *testing.T) {
	reg := &memoryBlockRegistry{
		blocks: map[string][]byte{
			"t1": mustJSON(t, object.TaskPayload{Image: "python:3.11-slim"}),
			"t2": mustJSON(t, object.TaskPayload{Image: "python:3.12-slim"}),
			"w1": mustJSON(t, object.TaskPayload{Image: "python:3.11-slim"}),
		},
	}

	rt := newFakeRuntime()
	rt.buildDelay = 40 * time.Millisecond
	daemon := core.NewDaemonCore(rt, reg, newMemoryTaskStore(), "/tmp/registry", nil)

	// Duplicate hashes in the slice must only trigger one build per unique hash
	err := daemon.PrebuildWorkflowImages(
		context.Background(),
		[]string{"t1", "t1", "t2"},
		[]string{"w1", "w1"},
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
	if err := os.MkdirAll(runtime.HostSecretsDir, 0700); err != nil {
		t.Skipf("cannot create %s in test environment: %v", runtime.HostSecretsDir, err)
	}

	taskRunID := "22222222-2222-2222-2222-222222222222"
	tokenPath := filepath.Join(runtime.HostSecretsDir, taskRunID+".token")
	dlPath := filepath.Join(runtime.HostSecretsDir, taskRunID+".dataloaders.json")

	if err := os.WriteFile(tokenPath, []byte("secret-token"), 0400); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dlPath, []byte(`{}`), 0400); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = os.Remove(tokenPath)
		_ = os.Remove(dlPath)
	})

	store := newMemoryTaskStore()
	store.tasks[taskRunID] = object.TaskRun{
		Id:          taskRunID,
		ContainerId: "ctr-finished-1234",
		Status:      object.StatusRunning,
	}

	rt := newFakeRuntime()
	rt.statuses["ctr-finished-1234"] = object.StatusDone

	daemon := core.NewDaemonCore(rt, &memoryBlockRegistry{}, store, "/tmp/registry", nil)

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
