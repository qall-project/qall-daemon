package core

import (
	"context"
	"encoding/json"
	"fmt"
	"net"

	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"

	builderobj "github.com/qall-project/qall-builder/pkg/object"
	"github.com/qall-project/qall-daemon/server/internal/object"
)

func toBuilderPayload(p object.TaskPayload) builderobj.BuildPayload {
	return builderobj.BuildPayload{
		Type:               p.Type,
		CodeFormat:         p.CodeFormat,
		Code:               p.Code,
		Requirements:       p.Requirements,
		Image:              p.Image,
		RuntimeQallVersion: p.RuntimeQallVersion,
		Dockerfile:         p.Dockerfile,
	}
}

func getTaskPayload(ctx context.Context, hash string, reg BlockRegistry) (object.TaskPayload, error) {
	raw, err := reg.GetBlock(ctx, hash)
	if err != nil {
		return object.TaskPayload{}, fmt.Errorf("read block %s: %w", hash, err)
	}

	var payload object.TaskPayload

	if err := json.Unmarshal(raw, &payload); err != nil {
		return object.TaskPayload{}, fmt.Errorf("decode block payload %s: %w", hash, err)
	}
	return payload, nil
}

// buildTaskImage builds (or retrieves from local cache) the Docker image for a task payload.
func (e *DaemonCore) buildTaskImage(ctx context.Context, payload object.TaskPayload) (string, error) {
	return e.runtime.CreateImage(ctx, "qall-task", toBuilderPayload(payload))
}

// buildWorkerImage builds (or retrieves from local cache) the Docker image for a worker payload.
func (e *DaemonCore) buildWorkerImage(ctx context.Context, payload object.TaskPayload) (string, error) {
	return e.runtime.CreateImage(ctx, "qall-worker", toBuilderPayload(payload))
}

// startQuantumWorker resolves the worker payload, builds its image, and starts the worker container.
func (e *DaemonCore) startQuantumWorker(
	ctx context.Context,
	taskRunId string,
	workerHash string,
	envVariables map[string]string,
	providerName string,
) (*object.WorkerRun, error) {
	workerPayload, err := getTaskPayload(ctx, workerHash, e.registry)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve worker payload %s: %w", workerHash, err)
	}

	workerImageTag, err := e.buildWorkerImage(ctx, workerPayload)
	if err != nil {
		return nil, fmt.Errorf("failed to build worker image %s: %w", workerHash, err)
	}

	return e.startQuantumWorkerWithImage(
		ctx,
		taskRunId,
		workerHash,
		workerImageTag,
		workerPayload,
		envVariables,
		providerName,
	)
}

// startQuantumWorkerWithImage starts a quantum worker container from an already-built image tag.
func (e *DaemonCore) startQuantumWorkerWithImage(
	ctx context.Context,
	taskRunId string,
	workerHash string,
	workerImageTag string,
	workerPayload object.TaskPayload,
	envVariables map[string]string,
	providerName string,
) (*object.WorkerRun, error) {
	workerRunId := uuid.New().String()
	containerName := fmt.Sprintf("qall-worker-%s", workerRunId[:8])
	port := "50055"
	token := uuid.New().String()

	workerArgs := object.WorkerRuntimeArgs{
		Payload:              workerPayload,
		WorkerRunId:          workerRunId,
		TaskRunId:            taskRunId,
		HostBlockRegistryDir: e.hostBlockRegistryDir,
		WorkerHash:           workerHash,
		Token:                token,
		Port:                 port,
		Name:                 containerName,
		EnvironmentVariables: envVariables,
	}

	containerID, err := e.runtime.StartWorker(ctx, workerImageTag, workerArgs)
	if err != nil {
		return nil, fmt.Errorf("failed to start worker container: %w", err)
	}

	workerRun := &object.WorkerRun{
		Id:          workerRunId,
		TaskRunId:   taskRunId,
		WorkerHash:  workerHash,
		ContainerId: containerID,
		Address:     net.JoinHostPort(containerName, port),
		Provider:    providerName,
		Status:      object.StatusRunning,
	}

	return workerRun, nil
}

// PrebuildWorkflowImages resolves and builds all task and worker images for a workflow concurrently.
// qall-builder enforces MaxConcurrency and singleflight deduplication under the hood.
func (e *DaemonCore) PrebuildWorkflowImages(ctx context.Context, taskHashes []string, workerHashes []string) error {
	g, groupCtx := errgroup.WithContext(ctx)

	seenTasks := make(map[string]struct{}, len(taskHashes))
	for _, th := range taskHashes {
		if th == "" {
			continue
		}
		if _, ok := seenTasks[th]; ok {
			continue
		}
		seenTasks[th] = struct{}{}

		taskHash := th
		g.Go(func() error {
			payload, err := getTaskPayload(groupCtx, taskHash, e.registry)
			if err != nil {
				return fmt.Errorf("resolve task payload %s: %w", taskHash, err)
			}
			if _, err := e.buildTaskImage(groupCtx, payload); err != nil {
				return fmt.Errorf("build task image %s: %w", taskHash, err)
			}
			return nil
		})
	}

	seenWorkers := make(map[string]struct{}, len(workerHashes))
	for _, wh := range workerHashes {
		if wh == "" {
			continue
		}
		if _, ok := seenWorkers[wh]; ok {
			continue
		}
		seenWorkers[wh] = struct{}{}

		workerHash := wh
		g.Go(func() error {
			payload, err := getTaskPayload(groupCtx, workerHash, e.registry)
			if err != nil {
				return fmt.Errorf("resolve worker payload %s: %w", workerHash, err)
			}
			if _, err := e.buildWorkerImage(groupCtx, payload); err != nil {
				return fmt.Errorf("build worker image %s: %w", workerHash, err)
			}
			return nil
		})
	}

	return g.Wait()
}
