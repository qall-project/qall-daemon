package tests

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/qall-project/qall-daemon/server/internal/datastore"
	"github.com/qall-project/qall-daemon/server/internal/object"
	"github.com/qall-project/qall-daemon/server/internal/runtime"
	dataobj "github.com/qall-project/qall-data/go/pkg/object"
	runnerbs "github.com/qall-project/qall-runner/pkg/blockstore"
)

var (
	_ runnerbs.BlockWorkspace = (*fakeBlockWorkspace)(nil)
	_ runtime.Runtime         = (*fakeContainerRuntime)(nil)
)

type fakeBlockWorkspace struct {
	localDir       string
	hasRemote      bool
	taskPayloads   map[string]dataobj.TaskPayload
	workerPayloads map[string]dataobj.WorkerPayload
}

func newFakeBlockWorkspace() *fakeBlockWorkspace {
	return &fakeBlockWorkspace{
		localDir:       "/tmp/registry",
		taskPayloads:   make(map[string]dataobj.TaskPayload),
		workerPayloads: make(map[string]dataobj.WorkerPayload),
	}
}

func (f *fakeBlockWorkspace) LocalDir() string { return f.localDir }
func (f *fakeBlockWorkspace) HasRemote() bool  { return f.hasRemote }

func (f *fakeBlockWorkspace) GetBlock(_ context.Context, hash string) ([]byte, error) {
	return nil, fmt.Errorf("%w: %s", runnerbs.ErrBlockNotFound, hash)
}

func (f *fakeBlockWorkspace) Fetch(_ context.Context, rootHashes []string, _ func(string)) ([]string, error) {
	return rootHashes, nil
}

func (f *fakeBlockWorkspace) GetTaskPayload(_ context.Context, hash string) (dataobj.TaskPayload, error) {
	tp, ok := f.taskPayloads[hash]
	if !ok {
		return dataobj.TaskPayload{}, fmt.Errorf("%w: task %s", runnerbs.ErrBlockNotFound, hash)
	}
	return tp, nil
}

func (f *fakeBlockWorkspace) GetWorkerPayload(_ context.Context, hash string) (dataobj.WorkerPayload, error) {
	wp, ok := f.workerPayloads[hash]
	if !ok {
		return dataobj.WorkerPayload{}, fmt.Errorf("%w: worker %s", runnerbs.ErrBlockNotFound, hash)
	}
	return wp, nil
}

func (f *fakeBlockWorkspace) GetPayload(_ context.Context, hash string) (dataobj.Payload, error) {
	if tp, ok := f.taskPayloads[hash]; ok {
		return tp.ToPayload(), nil
	}
	if wp, ok := f.workerPayloads[hash]; ok {
		return wp.ToPayload(), nil
	}
	return dataobj.Payload{}, fmt.Errorf("%w: %s", runnerbs.ErrBlockNotFound, hash)
}

func sampleTaskPayload(image string, requirements ...string) dataobj.TaskPayload {
	return dataobj.TaskPayload{
		Code:       "def task(): pass",
		CodeFormat: "python",
		Environment: dataobj.TaskEnvironment{
			Image:        image,
			Requirements: requirements,
		},
		Runtime: map[string]any{"qall_version": "0.1.0"},
	}
}

func sampleWorkerPayload(image string, requirements ...string) dataobj.WorkerPayload {
	return dataobj.WorkerPayload{
		Code:       "def worker(): pass",
		CodeFormat: "python",
		Environment: dataobj.WorkerEnvironment{
			Image:        image,
			Requirements: requirements,
		}.ToMap(),
		Runtime: map[string]any{"qall_version": "0.1.0"},
	}
}

type fakeBlockStore struct {
	blocks map[string][]byte
	hasErr error
	putErr error
	getErr error
}

func newFakeBlockStore() *fakeBlockStore {
	return &fakeBlockStore{blocks: make(map[string][]byte)}
}

func (m *fakeBlockStore) Has(_ context.Context, hash string) (bool, error) {
	if m.hasErr != nil {
		return false, m.hasErr
	}
	_, exists := m.blocks[hash]
	return exists, nil
}

func (m *fakeBlockStore) Put(_ context.Context, hash string, data []byte) error {
	if m.putErr != nil {
		return m.putErr
	}
	m.blocks[hash] = data
	return nil
}

func (m *fakeBlockStore) Get(_ context.Context, hash string) ([]byte, error) {
	if m.getErr != nil {
		return nil, m.getErr
	}
	data, exists := m.blocks[hash]
	if !exists {
		return nil, fmt.Errorf("block not found")
	}
	return data, nil
}

type fakeMetaStore struct {
	datastore.MetadataStore
	mu         sync.Mutex
	seq        int
	tasks      map[string]object.TaskRun
	workers    map[string]object.WorkerRun
	savedMetas []object.ArtifactMeta
	listMetas  []object.ArtifactMeta
	saveErr    error
	listErr    error
}

func newFakeMetaStore() *fakeMetaStore {
	return &fakeMetaStore{
		tasks:   make(map[string]object.TaskRun),
		workers: make(map[string]object.WorkerRun),
	}
}

func (s *fakeMetaStore) CreateTaskRun(_ context.Context, tr object.TaskRun) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq++
	id := fmt.Sprintf("11111111-1111-1111-1111-%012d", s.seq)
	tr.Id = id
	s.tasks[id] = tr
	return id, nil
}

func (s *fakeMetaStore) GetTaskRun(_ context.Context, id string) (object.TaskRun, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	tr, ok := s.tasks[id]
	if !ok {
		return object.TaskRun{}, fmt.Errorf("task run %s not found", id)
	}
	return tr, nil
}

func (s *fakeMetaStore) UpdateTaskRun(_ context.Context, tr object.TaskRun) (object.TaskRun, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tasks[tr.Id] = tr
	return tr, nil
}

func (s *fakeMetaStore) DeleteTaskRun(_ context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.tasks, id)
	return nil
}

func (s *fakeMetaStore) taskCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.tasks)
}

func (s *fakeMetaStore) CreateWorkerRun(_ context.Context, wr object.WorkerRun) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq++
	id := fmt.Sprintf("33333333-3333-3333-3333-%012d", s.seq)
	wr.Id = id
	s.workers[id] = wr
	return id, nil
}

func (s *fakeMetaStore) UpdateWorkerRun(_ context.Context, wr object.WorkerRun) (object.WorkerRun, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.workers[wr.Id] = wr
	return wr, nil
}

func (s *fakeMetaStore) ListWorkerRunsByTask(_ context.Context, taskRunID string) ([]object.WorkerRun, error) {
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

func (s *fakeMetaStore) DeleteWorkerRun(_ context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.workers, id)
	return nil
}

func (s *fakeMetaStore) CreateArtifactMeta(_ context.Context, meta object.ArtifactMeta) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.saveErr != nil {
		return s.saveErr
	}
	s.savedMetas = append(s.savedMetas, meta)
	return nil
}

func (s *fakeMetaStore) ListArtifactsByTask(_ context.Context, taskRunID string) ([]object.ArtifactMeta, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listErr != nil {
		return nil, s.listErr
	}
	var filtered []object.ArtifactMeta
	for _, meta := range s.listMetas {
		if meta.TaskRunID == taskRunID {
			filtered = append(filtered, meta)
		}
	}
	return filtered, nil
}

type fakeContainerRuntime struct {
	buildDelay        time.Duration
	activeBuilds      atomic.Int32
	maxParallelBuilds atomic.Int32
	totalBuilds       atomic.Int32
	startTaskErr      error

	mu             sync.Mutex
	startedWorkers []string
	stoppedIDs     []string
	statuses       map[string]object.RuntimeStatus
}

func newFakeRuntime() *fakeContainerRuntime {
	return &fakeContainerRuntime{statuses: make(map[string]object.RuntimeStatus)}
}

func (f *fakeContainerRuntime) CreateImage(ctx context.Context, targetImageName string, _ dataobj.Payload) (string, error) {
	f.totalBuilds.Add(1)
	cur := f.activeBuilds.Add(1)
	for {
		prev := f.maxParallelBuilds.Load()
		if cur <= prev || f.maxParallelBuilds.CompareAndSwap(prev, cur) {
			break
		}
	}
	defer f.activeBuilds.Add(-1)

	if f.buildDelay > 0 {
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(f.buildDelay):
		}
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
		return object.StatusDone, nil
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

func (f *fakeContainerRuntime) Remove(_ context.Context, _ string) error {
	return nil
}

func (f *fakeContainerRuntime) FinalizeTask(_ context.Context, _, _ string, _ bool) error {
	return nil
}

func (f *fakeContainerRuntime) ReapTaskDataloaderVolumes(_ context.Context, _ string) error {
	return nil
}

func (f *fakeContainerRuntime) ReapRunDataloaderVolumes(_ context.Context, _ string) error {
	return nil
}

func (f *fakeContainerRuntime) RemoveDataloaderVolumes(_ context.Context, _ string, _ []string) error {
	return nil
}

func (f *fakeContainerRuntime) StopAll(_ context.Context) error { return nil }
func (f *fakeContainerRuntime) Close() error                    { return nil }

func (f *fakeContainerRuntime) finishAll() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for id := range f.statuses {
		f.statuses[id] = object.StatusDone
	}
}
