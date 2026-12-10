package tests

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ipld/go-ipld-prime/node/basicnode"
	builderobj "github.com/qall-project/qall-builder/pkg/object"
	"github.com/qall-project/qall-daemon/server/internal/core"
	"github.com/qall-project/qall-daemon/server/internal/datastore"
	"github.com/qall-project/qall-daemon/server/internal/object"
	"github.com/qall-project/qall-daemon/server/internal/registry"
	"github.com/qall-project/qall-daemon/server/internal/runtime"
)

// --- Fakes ---

type memoryBlockRegistry struct {
	registry.RegistryProvider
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
	datastore.MetadataStore
	mu      sync.Mutex
	seq     int
	tasks   map[string]object.TaskRun
	workers map[string]object.WorkerRun
}

func newMemoryTaskStore() *memoryTaskStore {
	return &memoryTaskStore{
		tasks:   make(map[string]object.TaskRun),
		workers: make(map[string]object.WorkerRun),
	}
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

func (s *memoryTaskStore) CreateWorkerRun(_ context.Context, wr object.WorkerRun) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq++
	id := fmt.Sprintf("33333333-3333-3333-3333-%012d", s.seq)
	wr.Id = id
	s.workers[id] = wr
	return id, nil
}

func (s *memoryTaskStore) UpdateWorkerRun(_ context.Context, wr object.WorkerRun) (object.WorkerRun, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.workers[wr.Id] = wr
	return wr, nil
}

func (s *memoryTaskStore) ListWorkerRunsByTask(_ context.Context, taskRunID string) ([]object.WorkerRun, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []object.WorkerRun
	for _, w := range s.workers {
		if w.TaskRunId == taskRunID {
			out = append(out, w)
		}
	}
	return out, nil
}

func (s *memoryTaskStore) DeleteWorkerRun(_ context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.workers, id)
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

func (f *fakeContainerRuntime) StopAll(_ context.Context) error {
	return nil
}

func (f *fakeContainerRuntime) Close() error {
	return nil
}

// --- DAG-CBOR Worker Block Helpers ---

func createWorkerNodeBlock(t *testing.T, payloadHash string) (string, []byte) {
	t.Helper()
	nb := basicnode.Prototype.Map.NewBuilder()
	ma, _ := nb.BeginMap(2)

	ma.AssembleKey().AssignString("type")
	ma.AssembleValue().AssignString("worker_node")

	ma.AssembleKey().AssignString("payload_hash")
	ma.AssembleValue().AssignString(payloadHash)

	ma.Finish()
	return encodeAndHash(t, nb.Build())
}

func createWorkerPayloadBlock(
	t *testing.T,
	code, codeFormat, qallVersion, image string,
	requirements []string,
) (string, []byte) {
	t.Helper()
	nb := basicnode.Prototype.Map.NewBuilder()
	ma, _ := nb.BeginMap(5)

	ma.AssembleKey().AssignString("type")
	ma.AssembleValue().AssignString("worker_payload")

	ma.AssembleKey().AssignString("code_format")
	ma.AssembleValue().AssignString(codeFormat)

	ma.AssembleKey().AssignString("code")
	ma.AssembleValue().AssignString(code)

	ma.AssembleKey().AssignString("runtime")
	runMa, _ := ma.AssembleValue().BeginMap(1)
	runMa.AssembleKey().AssignString("qall_version")
	runMa.AssembleValue().AssignString(qallVersion)
	runMa.Finish()

	ma.AssembleKey().AssignString("environment")
	envMa, _ := ma.AssembleValue().BeginMap(2)
	envMa.AssembleKey().AssignString("image")
	envMa.AssembleValue().AssignString(image)
	envMa.AssembleKey().AssignString("requirements")
	reqMa, _ := envMa.AssembleValue().BeginList(int64(len(requirements)))
	for _, r := range requirements {
		reqMa.AssembleValue().AssignString(r)
	}
	reqMa.Finish()
	envMa.Finish()

	ma.Finish()
	return encodeAndHash(t, nb.Build())
}

// --- Tests ---

func TestRunTask_BuildsTaskAndWorkerImagesInParallel(t *testing.T) {
	taskPayloadHash, taskPayloadData := createTaskPayloadBlock(
		t, "def task(): pass", "python", "0.1.0", "python:3.11-slim", []string{"numpy"}, nil,
	)
	taskNodeHash, taskNodeData := createTaskNodeBlock(t, taskPayloadHash)

	workerPayloadHash, workerPayloadData := createWorkerPayloadBlock(
		t, "def worker(): pass", "python", "0.1.0", "python:3.11-slim", []string{"qiskit"},
	)
	workerNodeHash, workerNodeData := createWorkerNodeBlock(t, workerPayloadHash)

	reg := &memoryBlockRegistry{
		blocks: map[string][]byte{
			taskPayloadHash:   taskPayloadData,
			taskNodeHash:      taskNodeData,
			workerPayloadHash: workerPayloadData,
			workerNodeHash:    workerNodeData,
		},
	}

	rt := newFakeRuntime()
	rt.buildDelay = 50 * time.Millisecond
	store := newMemoryTaskStore()

	daemon, err := core.NewDaemonCore(reg, "/tmp/registry", store, nil, rt)
	if err != nil {
		t.Fatalf("NewDaemonCore failed: %v", err)
	}

	ctx := context.Background()
	if _, err := daemon.CreateResourceAssignment(ctx, "qaas", taskNodeHash, workerNodeHash, []string{"QPU-SIRIUS"}); err != nil {
		t.Fatalf("CreateResourceAssignment failed: %v", err)
	}

	run, err := daemon.RunTask(ctx, taskNodeHash, "", nil, "wf-run-001", nil)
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
	taskPayloadHash, taskPayloadData := createTaskPayloadBlock(
		t, "def task(): pass", "python", "0.1.0", "python:3.11-slim", nil, nil,
	)
	taskNodeHash, taskNodeData := createTaskNodeBlock(t, taskPayloadHash)

	workerPayloadHash, workerPayloadData := createWorkerPayloadBlock(
		t, "def worker(): pass", "python", "0.1.0", "python:3.11-slim", nil,
	)
	workerNodeHash, workerNodeData := createWorkerNodeBlock(t, workerPayloadHash)

	reg := &memoryBlockRegistry{
		blocks: map[string][]byte{
			taskPayloadHash:   taskPayloadData,
			taskNodeHash:      taskNodeData,
			workerPayloadHash: workerPayloadData,
			workerNodeHash:    workerNodeData,
		},
	}

	rt := newFakeRuntime()
	rt.startTaskErr = errors.New("docker container create failed")
	store := newMemoryTaskStore()

	daemon, err := core.NewDaemonCore(reg, "/tmp/registry", store, nil, rt)
	if err != nil {
		t.Fatalf("NewDaemonCore failed: %v", err)
	}

	ctx := context.Background()
	if _, err := daemon.CreateResourceAssignment(ctx, "qaas", taskNodeHash, workerNodeHash, nil); err != nil {
		t.Fatalf("CreateResourceAssignment failed: %v", err)
	}

	if _, err := daemon.RunTask(ctx, taskNodeHash, "", nil, "wf-run-002", nil); err == nil {
		t.Fatal("expected error when StartTask fails")
	}

	if len(rt.startedWorkers) != 1 || len(rt.stoppedIDs) != 1 || rt.stoppedIDs[0] != rt.startedWorkers[0] {
		t.Fatalf("expected started worker %v to be stopped on rollback, stopped=%v", rt.startedWorkers, rt.stoppedIDs)
	}
	if len(store.tasks) != 0 {
		t.Fatalf("expected failed task run to be deleted from store, remaining=%d", len(store.tasks))
	}
}

func TestPrebuildWorkflowImages_DeduplicatesAndBuildsConcurrently(t *testing.T) {
	t1PayloadHash, t1PayloadData := createTaskPayloadBlock(t, "pass", "python", "0.1.0", "python:3.11", nil, nil)
	t1NodeHash, t1NodeData := createTaskNodeBlock(t, t1PayloadHash)

	t2PayloadHash, t2PayloadData := createTaskPayloadBlock(t, "pass", "python", "0.1.0", "python:3.12", nil, nil)
	t2NodeHash, t2NodeData := createTaskNodeBlock(t, t2PayloadHash)

	w1PayloadHash, w1PayloadData := createWorkerPayloadBlock(t, "pass", "python", "0.1.0", "python:3.11", []string{"qiskit"})
	w1NodeHash, w1NodeData := createWorkerNodeBlock(t, w1PayloadHash)

	reg := &memoryBlockRegistry{
		blocks: map[string][]byte{
			t1PayloadHash: t1PayloadData, t1NodeHash: t1NodeData,
			t2PayloadHash: t2PayloadData, t2NodeHash: t2NodeData,
			w1PayloadHash: w1PayloadData, w1NodeHash: w1NodeData,
		},
	}

	rt := newFakeRuntime()
	rt.buildDelay = 40 * time.Millisecond

	daemon, err := core.NewDaemonCore(reg, "/tmp/registry", newMemoryTaskStore(), nil, rt)
	if err != nil {
		t.Fatalf("NewDaemonCore failed: %v", err)
	}

	// Duplicate hashes in the slice must only trigger one build per unique hash
	err = daemon.PrebuildWorkflowImages(
		context.Background(),
		[]string{"", t1NodeHash, t1NodeHash, t2NodeHash},
		[]string{"", w1NodeHash, w1NodeHash},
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

	daemon, err := core.NewDaemonCore(&memoryBlockRegistry{}, "/tmp/registry", store, nil, rt)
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
