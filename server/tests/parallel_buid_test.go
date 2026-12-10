package tests

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	builderobj "github.com/qall-project/qall-builder/pkg/object"
	"github.com/qall-project/qall-daemon/server/internal/core"
	"github.com/qall-project/qall-daemon/server/internal/object"
)

type parallelMockRuntime struct {
	mockContainerRuntime
	buildDelay        time.Duration
	activeBuilds      atomic.Int32
	maxParallelBuilds atomic.Int32
	totalBuilds       atomic.Int32
	startTaskErr      error

	mu             sync.Mutex
	startedWorkers []string
	stoppedIDs     []string
}

func (r *parallelMockRuntime) CreateImage(ctx context.Context, targetImageName string, _ builderobj.BuildPayload) (string, error) {
	r.totalBuilds.Add(1)
	cur := r.activeBuilds.Add(1)
	for {
		prev := r.maxParallelBuilds.Load()
		if cur <= prev || r.maxParallelBuilds.CompareAndSwap(prev, cur) {
			break
		}
	}
	defer r.activeBuilds.Add(-1)

	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case <-time.After(r.buildDelay):
		return targetImageName + ":deadbeef01020304", nil
	}
}

func (r *parallelMockRuntime) StartWorker(_ context.Context, _ string, args object.WorkerRuntimeArgs) (string, error) {
	id := "worker-" + args.WorkerRunId[:8]
	r.mu.Lock()
	r.startedWorkers = append(r.startedWorkers, id)
	r.mu.Unlock()
	return id, nil
}

func (r *parallelMockRuntime) StartTask(ctx context.Context, image string, args object.TaskRuntimeArgs) (string, error) {
	if r.startTaskErr != nil {
		return "", r.startTaskErr
	}
	return r.mockContainerRuntime.StartTask(ctx, image, args)
}

func (r *parallelMockRuntime) Stop(_ context.Context, id string) error {
	r.mu.Lock()
	r.stoppedIDs = append(r.stoppedIDs, id)
	r.mu.Unlock()
	return nil
}

func TestRunTask_BuildsTaskAndWorkerImagesConcurrently(t *testing.T) {
	taskPayloadHash, taskPayloadData := createTaskPayloadBlock(
		t, "def task(): pass", "python", "0.1.0", "python:3.11-slim", []string{"numpy"}, nil,
	)
	taskNodeHash, taskNodeData := createTaskNodeBlock(t, taskPayloadHash)

	workerPayloadHash, workerPayloadData := createWorkerPayloadBlock(
		t, "def worker(): pass", "python", "0.1.0", "python:3.11-slim", []string{"qiskit"},
	)
	workerNodeHash, workerNodeData := createWorkerNodeBlock(t, workerPayloadHash)

	reg := &mockRegistry{
		blocks: map[string][]byte{
			taskPayloadHash:   taskPayloadData,
			taskNodeHash:      taskNodeData,
			workerPayloadHash: workerPayloadData,
			workerNodeHash:    workerNodeData,
		},
	}

	rt := &parallelMockRuntime{buildDelay: 50 * time.Millisecond}
	taskStore := setupTestDB(t)
	defer taskStore.Close()

	engine, err := core.NewDaemonCore(reg, "/tmp/registry", taskStore, newMockBlockStore(), rt)
	if err != nil {
		t.Fatalf("NewDaemonCore failed: %v", err)
	}

	ctx := context.Background()
	if _, err := engine.CreateResourceAssignment(ctx, "qaas", taskNodeHash, workerNodeHash, []string{"QPU-SIRIUS"}); err != nil {
		t.Fatalf("CreateResourceAssignment failed: %v", err)
	}

	run, err := engine.RunTask(ctx, taskNodeHash, "", nil, "wf-run-parallel", nil)
	if err != nil {
		t.Fatalf("RunTask failed: %v", err)
	}
	if run.Status != object.StatusRunning {
		t.Fatalf("expected StatusRunning, got %s", run.Status)
	}
	if rt.totalBuilds.Load() != 2 {
		t.Fatalf("expected 2 builds (task + worker), got %d", rt.totalBuilds.Load())
	}
	if rt.maxParallelBuilds.Load() < 2 {
		t.Fatalf("expected task and worker images to build in parallel, maxParallelBuilds=%d", rt.maxParallelBuilds.Load())
	}
}

func TestRunTask_RollsBackWorkerOnTaskStartFailure(t *testing.T) {
	taskPayloadHash, taskPayloadData := createTaskPayloadBlock(
		t, "def task(): pass", "python", "0.1.0", "python:3.11-slim", nil, nil,
	)
	taskNodeHash, taskNodeData := createTaskNodeBlock(t, taskPayloadHash)

	workerPayloadHash, workerPayloadData := createWorkerPayloadBlock(
		t, "def worker(): pass", "python", "0.1.0", "python:3.11-slim", nil,
	)
	workerNodeHash, workerNodeData := createWorkerNodeBlock(t, workerPayloadHash)

	reg := &mockRegistry{
		blocks: map[string][]byte{
			taskPayloadHash:   taskPayloadData,
			taskNodeHash:      taskNodeData,
			workerPayloadHash: workerPayloadData,
			workerNodeHash:    workerNodeData,
		},
	}

	rt := &parallelMockRuntime{startTaskErr: errors.New("container start failed")}
	taskStore := setupTestDB(t)
	defer taskStore.Close()

	engine, err := core.NewDaemonCore(reg, "/tmp/registry", taskStore, newMockBlockStore(), rt)
	if err != nil {
		t.Fatalf("NewDaemonCore failed: %v", err)
	}

	ctx := context.Background()
	if _, err := engine.CreateResourceAssignment(ctx, "qaas", taskNodeHash, workerNodeHash, nil); err != nil {
		t.Fatalf("CreateResourceAssignment failed: %v", err)
	}

	if _, err := engine.RunTask(ctx, taskNodeHash, "", nil, "wf-run-rollback", nil); err == nil {
		t.Fatal("expected error when StartTask fails")
	}

	if len(rt.startedWorkers) != 1 || len(rt.stoppedIDs) != 1 || rt.stoppedIDs[0] != rt.startedWorkers[0] {
		t.Fatalf("expected started worker %v to be stopped on rollback, stopped=%v", rt.startedWorkers, rt.stoppedIDs)
	}
}

func TestPrebuildWorkflowImages_DeduplicatesAndBuildsConcurrently_3(t *testing.T) {
	t1PayloadHash, t1PayloadData := createTaskPayloadBlock(t, "pass", "python", "0.1.0", "python:3.11", nil, nil)
	t1NodeHash, t1NodeData := createTaskNodeBlock(t, t1PayloadHash)

	t2PayloadHash, t2PayloadData := createTaskPayloadBlock(t, "pass", "python", "0.1.0", "python:3.12", nil, nil)
	t2NodeHash, t2NodeData := createTaskNodeBlock(t, t2PayloadHash)

	w1PayloadHash, w1PayloadData := createWorkerPayloadBlock(t, "pass", "python", "0.1.0", "python:3.11", []string{"qiskit"})
	w1NodeHash, w1NodeData := createWorkerNodeBlock(t, w1PayloadHash)

	reg := &mockRegistry{
		blocks: map[string][]byte{
			t1PayloadHash: t1PayloadData, t1NodeHash: t1NodeData,
			t2PayloadHash: t2PayloadData, t2NodeHash: t2NodeData,
			w1PayloadHash: w1PayloadData, w1NodeHash: w1NodeData,
		},
	}

	rt := &parallelMockRuntime{buildDelay: 40 * time.Millisecond}
	engine, err := core.NewDaemonCore(reg, "/tmp/registry", nil, nil, rt)
	if err != nil {
		t.Fatalf("NewDaemonCore failed: %v", err)
	}

	err = engine.PrebuildWorkflowImages(
		context.Background(),
		[]string{t1NodeHash, t1NodeHash, t2NodeHash},
		[]string{w1NodeHash, w1NodeHash},
	)
	if err != nil {
		t.Fatalf("PrebuildWorkflowImages failed: %v", err)
	}

	if rt.totalBuilds.Load() != 3 {
		t.Fatalf("expected 3 unique image builds, got %d", rt.totalBuilds.Load())
	}
	if rt.maxParallelBuilds.Load() < 2 {
		t.Fatalf("expected parallel image builds, maxParallelBuilds=%d", rt.maxParallelBuilds.Load())
	}
}
