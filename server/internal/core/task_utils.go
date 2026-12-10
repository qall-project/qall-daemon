package core

import (
	"context"
	"fmt"
	"log"
	"net"
	"strings"

	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"

	builderobj "github.com/qall-project/qall-builder/pkg/object"
	"github.com/qall-project/qall-daemon/server/internal/object"
)

const defaultImage = "docker-proxy.internal.scaleway.com/python:3.13-slim"

func resolveImage(img string) string {
	if strings.TrimSpace(img) == "" {
		return defaultImage
	}
	return img
}

func toBuilderPayload(p *object.TaskPayload) builderobj.BuildPayload {
	return builderobj.BuildPayload{
		Type:               p.Type,
		CodeFormat:         p.CodeFormat,
		Code:               p.Code,
		Requirements:       p.Requirements,
		Image:              resolveImage(p.Image),
		RuntimeQallVersion: p.RuntimeQallVersion,
		Dockerfile:         p.Dockerfile,
	}
}

func toBuilderWPayload(p *object.WorkerPayload) builderobj.BuildPayload {
	return builderobj.BuildPayload{
		Type:               p.Type,
		CodeFormat:         p.CodeFormat,
		Code:               p.Code,
		Requirements:       p.Requirements,
		Image:              resolveImage(p.Image),
		RuntimeQallVersion: p.RuntimeQallVersion,
		Dockerfile:         p.Dockerfile,
	}
}

// buildTaskImage builds (or retrieves from local cache) the Docker image for a task payload.
func (e *DaemonCore) buildTaskImage(ctx context.Context, payload *object.TaskPayload) (string, error) {
	return e.runtime.CreateImage(ctx, "qall-task", toBuilderPayload(payload))
}

// buildWorkerImage builds (or retrieves from local cache) the Docker image for a worker payload.
func (e *DaemonCore) buildWorkerImage(ctx context.Context, payload *object.WorkerPayload) (string, error) {
	return e.runtime.CreateImage(ctx, "qall-worker", toBuilderWPayload(payload))
}

// startQuantumWorker resolves the worker payload, builds its image, and starts the worker container.
func (e *DaemonCore) startQuantumWorker(
	ctx context.Context,
	taskRunId string,
	workerHash string,
	envVariables map[string]string,
	providerName string,
) (*object.WorkerRun, error) {
	workerPayload, err := GetWorkerPayload(ctx, workerHash, e.registry)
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

func (e *DaemonCore) startQuantumWorkerWithImage(
	ctx context.Context,
	taskRunId string,
	workerHash string,
	workerImageTag string,
	workerPayload *object.WorkerPayload,
	envVariables map[string]string,
	providerName string,
) (*object.WorkerRun, error) {
	workerRun := &object.WorkerRun{
		TaskRunId: taskRunId,
		Status:    object.StatusPending,
	}

	workerRunId, err := e.taskStore.CreateWorkerRun(ctx, *workerRun)
	if err != nil {
		return nil, fmt.Errorf("failed to persist worker run: %w", err)
	}
	workerRun.Id = workerRunId

	containerName := fmt.Sprintf("qall-worker-%s", workerRunId[:8])
	port := "50051"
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
		_ = e.taskStore.DeleteWorkerRun(ctx, workerRunId)
		return nil, fmt.Errorf("failed to start worker %s: %w", workerHash, err)
	}

	workerRun.ContainerId = containerID
	workerRun.Address = net.JoinHostPort(containerName, port)
	workerRun.Status = object.StatusRunning

	if _, err := e.taskStore.UpdateWorkerRun(ctx, *workerRun); err != nil {
		_ = e.stopWorkerRun(ctx, workerRun)
		_ = e.taskStore.DeleteWorkerRun(ctx, workerRunId)
		return nil, fmt.Errorf("failed to update worker run %s: %w", workerRunId, err)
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
			payload, err := GetTaskPayload(groupCtx, taskHash, e.registry)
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
			payload, err := GetWorkerPayload(groupCtx, workerHash, e.registry)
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

func (e *DaemonCore) buildProviderEnvVars(providerName string, envs map[string]string) map[string]string {
	if len(envs) == 0 {
		return nil
	}

	envVars := make(map[string]string)
	cleanProvider := strings.ToUpper(strings.TrimSpace(providerName))

	envVars["QALL_PROVIDER_NAME"] = cleanProvider

	for rawKey, value := range envs {
		trimmedKey := strings.TrimSpace(rawKey)
		if trimmedKey == "" {
			continue
		}

		// Normalize key format (e.g., "secret-key" -> "SECRET_KEY")
		normalizedKey := strings.ToUpper(strings.ReplaceAll(trimmedKey, "-", "_"))

		envVars[fmt.Sprintf("QALL_PROVIDER_%s", normalizedKey)] = value
	}

	return envVars
}

func (e *DaemonCore) stopWorkerRun(
	ctx context.Context,
	worker *object.WorkerRun,
) error {
	if worker == nil {
		return nil
	}

	err := e.runtime.Stop(
		ctx,
		worker.ContainerId,
	)

	return err
}

func (e *DaemonCore) watchTaskRun(ctx context.Context, taskRun object.TaskRun) {
	watchdogCtx := context.WithoutCancel(ctx)

	_ = e.watchdog.Watch(
		taskRun.Id,
		func() bool {
			currentTaskRun, err := e.taskStore.GetTaskRun(watchdogCtx, taskRun.Id)

			if err != nil {
				log.Printf("[Watchdog Warning] Failed to get task run %s: %v", taskRun.Id, err)
				return false
			}

			status, err := e.runtime.GetStatus(watchdogCtx, currentTaskRun.ContainerId)

			if err != nil {
				log.Printf("[Watchdog Warning] Failed to inspect container %s: %v", currentTaskRun.ContainerId, err)
				return false
			}

			return status == object.StatusDone || status == object.StatusError
		},
		func() {
			log.Printf("[Watchdog] TaskRun %s completed. Stopping associated quantum workers...", taskRun.Id)
			if err := e.onTaskRunFinished(watchdogCtx, taskRun.Id); err != nil {
				log.Printf("[Watchdog Error] Failed to cleanup workers for task %s: %v", taskRun.Id, err)
			}
		},
	)
}

func (e *DaemonCore) onTaskRunFinished(
	ctx context.Context,
	taskRunID string,
) error {
	workers, err := e.taskStore.ListWorkerRunsByTask(
		ctx,
		taskRunID,
	)

	if err != nil {
		log.Printf(
			"[Warning] Failed to list workers for task %s: %v",
			taskRunID,
			err,
		)

		return err
	}

	for _, worker := range workers {
		e.stopWorkerRun(ctx, &worker)

		if err := e.taskStore.DeleteWorkerRun(
			ctx,
			worker.Id,
		); err != nil {
			log.Printf(
				"[Warning] Failed to delete worker run %s: %v",
				worker.Id,
				err,
			)

			return err
		}
	}

	return nil
}
