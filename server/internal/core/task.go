package core

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"

	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"

	"github.com/qall-project/qall-daemon/server/internal/object"
	"github.com/qall-project/qall-daemon/server/internal/runtime"
)

func (e *DaemonCore) RunTask(
	ctx context.Context,
	taskHash string,
	artifactHash string,
	providerCredentials map[string]string,
	workflowRunId string,
	dataloaderEntries []object.DataloaderEntry,
) (*object.TaskRun, error) {
	if taskHash == "" {
		return nil, fmt.Errorf("TaskHash can't be empty")
	}

	if workflowRunId == "" {
		return nil, fmt.Errorf("WorkflowRunId can't be empty: the daemon scopes each task's shared filesystem (/workdir) per workflow run, so a run identifier is mandatory")
	}

	// Cache the run's dataloader table (no-op for child submissions, which are
	// resolved against the entries registered by the parent request).
	e.RegisterRunDataloaders(workflowRunId, dataloaderEntries)

	taskPayload, err := GetTaskPayload(ctx, taskHash, e.registry)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve task payload: %w", err)
	}

	taskRun := object.TaskRun{
		Status: object.StatusPending,
	}

	taskRunId, err := e.taskStore.CreateTaskRun(ctx, taskRun)
	if err != nil {
		return nil, fmt.Errorf("failed to persist task run: %w", err)
	}
	taskRun.Id = taskRunId

	providerName := "local"
	resourceName := "local"
	workerHash := ""
	assignment, exists := e.resourceAssignments[taskHash]

	if providerCredentials == nil {
		providerCredentials = make(map[string]string)
	}

	if exists {
		providerName = assignment.ResourceProvider
		workerHash = assignment.WorkerHash

		if len(assignment.ResourceNames) > 0 {
			resourceName = assignment.ResourceNames[0]
			providerCredentials["target_resource"] = resourceName
		}
	}

	envVariables := e.buildProviderEnvVars(providerName, providerCredentials)

	// Build the task image and (if required) the worker image in parallel.
	var (
		taskImageTag   string
		workerImageTag string
		workerPayload  *object.WorkerPayload
	)

	buildGroup, buildCtx := errgroup.WithContext(ctx)

	buildGroup.Go(func() error {
		tag, buildErr := e.buildTaskImage(buildCtx, taskPayload)
		if buildErr != nil {
			return fmt.Errorf("failed to build task image: %w", buildErr)
		}

		taskImageTag = tag

		return nil
	})

	if workerHash != "" {
		buildGroup.Go(func() error {
			wp, payloadErr := GetWorkerPayload(buildCtx, workerHash, e.registry)
			if payloadErr != nil {
				return fmt.Errorf("failed to resolve worker payload: %w", payloadErr)
			}

			workerPayload = wp

			tag, buildErr := e.buildWorkerImage(buildCtx, wp)
			if buildErr != nil {
				return fmt.Errorf("failed to build worker image: %w", buildErr)
			}

			workerImageTag = tag

			return nil
		})
	}

	if err := buildGroup.Wait(); err != nil {
		_ = e.taskStore.DeleteTaskRun(ctx, taskRun.Id)
		return nil, err
	}

	token := uuid.New().String()
	var workerAddresses []string
	var workerRun *object.WorkerRun

	if workerHash != "" {
		workerRun, err = e.startQuantumWorkerWithImage(
			ctx,
			taskRun.Id,
			workerHash,
			workerImageTag,
			workerPayload,
			envVariables,
			providerName,
		)

		if err != nil {
			_ = e.taskStore.DeleteTaskRun(ctx, taskRun.Id)
			return nil, fmt.Errorf("failed to start quantum worker: %w", err)
		}

		workerAddresses = append(workerAddresses, workerRun.Address)
	}

	taskRuntimeArgs := object.TaskRuntimeArgs{
		Payload:              taskPayload,
		TaskRunId:            taskRunId,
		WorkflowRunId:        workflowRunId,
		HostBlockRegistryDir: e.hostBlockRegistryDir,
		TaskHash:             taskHash,
		ArtifactHash:         artifactHash,
		Token:                token,
		WorkerAddresses:      workerAddresses,
		Name:                 fmt.Sprintf("qall-task-%s", taskRunId[:8]),
		EnvironmentVariables: envVariables,
		Dataloaders:          e.DataloadersForTask(workflowRunId, taskHash),
	}

	// Reference the run's dataloader volumes before starting the container:
	// every failure path below releases them again so a task that never runs
	// cannot keep a volume alive.
	dataloaderNames := e.acquireRunDataloaderVolumes(workflowRunId, taskRuntimeArgs.Dataloaders)
	e.recordTaskDataloaderScope(taskRun.Id, workflowRunId, dataloaderNames)

	containerID, err := e.runtime.StartTask(ctx, taskImageTag, taskRuntimeArgs)

	if err != nil {
		e.releaseTaskDataloaderVolumes(ctx, taskRun.Id)
		if workerRun != nil {
			e.stopWorkerRun(ctx, workerRun)
		}
		_ = e.taskStore.DeleteTaskRun(ctx, taskRun.Id)
		return nil, fmt.Errorf("runtime execution failed: %w", err)
	}

	taskRun.ContainerId = containerID
	taskRun.Status = object.StatusRunning

	if _, err := e.taskStore.UpdateTaskRun(
		ctx,
		taskRun,
	); err != nil {
		e.releaseTaskDataloaderVolumes(ctx, taskRun.Id)
		e.runtime.Stop(ctx, containerID)

		if workerRun != nil {
			e.stopWorkerRun(ctx, workerRun)
		}

		return nil, fmt.Errorf("failed to persist task container: %w", err)
	}

	e.watchTaskRun(ctx, taskRun)

	return &taskRun, nil
}

func (e *DaemonCore) GetTaskStatus(ctx context.Context, taskRunId string) (*object.TaskRun, error) {
	taskRun, err := e.taskStore.GetTaskRun(ctx, taskRunId)
	if err != nil {
		return nil, fmt.Errorf("error querying task store: %w", err)
	}

	// If the task already reached a terminal state, return it directly:
	// successful containers are removed on completion, so re-querying Docker
	// would otherwise report StatusUnknown.
	if taskRun.Status == object.StatusDone || taskRun.Status == object.StatusError {
		return &object.TaskRun{
			Id:     taskRunId,
			Status: taskRun.Status,
		}, nil
	}

	log.Printf("[Daemon] task run ID %s mapped to container ID %s", taskRunId, taskRun.ContainerId[:8])

	status, err := e.runtime.GetStatus(ctx, taskRun.ContainerId)
	if err != nil {
		return nil, fmt.Errorf("failed to check worker status: %w", err)
	}

	if status == object.StatusDone || status == object.StatusError {
		tokenFilename := fmt.Sprintf("%s.token", taskRunId)
		tokenPath := filepath.Join(runtime.HostSecretsDir, tokenFilename)

		if err := os.Remove(tokenPath); err != nil && !os.IsNotExist(err) {
			return nil, fmt.Errorf("failed to remove token file %s for task run ID %s: %w", tokenPath, taskRunId, err)
		}

		// Remove the container (and its per-task volumes) on success;
		// keep failed containers intact for `docker logs` debugging.
		e.finalizeTaskContainer(ctx, taskRun.ContainerId, taskRunId, status == object.StatusDone)

		// Release the dataloader volumes this task referenced; the volumes
		// whose reference count reached zero are removed from Docker.
		e.releaseTaskDataloaderVolumes(ctx, taskRunId)

		taskRun.Status = status
		if _, err := e.taskStore.UpdateTaskRun(ctx, taskRun); err != nil {
			log.Printf("[Daemon] failed to persist terminal status %s for task run %s: %v", status, taskRunId, err)
		}
	}

	return &object.TaskRun{
		Id:     taskRunId,
		Status: status,
	}, nil
}
