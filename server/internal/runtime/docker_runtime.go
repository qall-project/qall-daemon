package runtime

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"

	dataobj "github.com/qall-project/qall-data/go/pkg/object"

	builderbackend "github.com/qall-project/qall-builder/pkg/builder"
	buildercore "github.com/qall-project/qall-builder/pkg/core"
	"github.com/qall-project/qall-builder/pkg/dockerfile"
	builderobj "github.com/qall-project/qall-builder/pkg/object"

	runnerdocker "github.com/qall-project/qall-runner/pkg/backend"
	runnercore "github.com/qall-project/qall-runner/pkg/core"
	runnerobj "github.com/qall-project/qall-runner/pkg/object"

	runnerbs "github.com/qall-project/qall-runner/pkg/blockstore"

	"github.com/qall-project/qall-daemon/server/internal/object"
)

const (
	HostSecretsDir = "/tmp/qall-secrets"
	HostSandboxDir = "/tmp/qall/unifs"
)

type Options struct {
	DaemonAddr     string
	DaemonGrpcPort string
	MaxConcurrency int
	BlockWorkspace runnerbs.BlockWorkspace // Optional; nil keeps direct HostBlockRegistryDir mounting
	Logger         *slog.Logger
}

type DockerRuntime struct {
	mobyBackend *builderbackend.MobyBackend
	builder     *buildercore.Core
	runner      *runnercore.Core
	logger      *slog.Logger
}

func NewDockerRuntime(ctx context.Context, opts Options) (*DockerRuntime, error) {
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}

	maxConcurrency := opts.MaxConcurrency
	if maxConcurrency <= 0 {
		maxConcurrency = 4
	}

	mobyBackend, err := builderbackend.NewMobyBackend()

	if err != nil {
		return nil, fmt.Errorf("init builder backend: %w", err)
	}

	builder, err := buildercore.NewCore(
		mobyBackend,
		dockerfile.NewGenerator(),
		buildercore.Config{
			MaxConcurrency: maxConcurrency,
			ImageChecker:   mobyBackend,
		},
		logger,
	)

	if err != nil {
		_ = mobyBackend.Close()
		return nil, fmt.Errorf("init qall-builder: %w", err)
	}

	runnerBackend, err := runnerdocker.NewBackend(ctx, runnerdocker.Config{
		DaemonAddr:            opts.DaemonAddr,
		DaemonGRPCPort:        opts.DaemonGrpcPort,
		SecretsDir:            HostSecretsDir,
		SandboxDir:            HostSandboxDir,
		AllowLocalDataloaders: true,
	}, logger)

	if err != nil {
		_ = mobyBackend.Close()
		return nil, fmt.Errorf("init runner backend: %w", err)
	}

	runner, err := runnercore.NewCore(
		runnerBackend,
		opts.BlockWorkspace,
		runnercore.Config{
			DefaultPullPolicy: runnerobj.PullIfNotPresent,
		},
		logger,
	)

	if err != nil {
		_ = runnerBackend.Close()
		_ = mobyBackend.Close()
		return nil, fmt.Errorf("init qall-runner: %w", err)
	}

	return &DockerRuntime{
		mobyBackend: mobyBackend,
		builder:     builder,
		runner:      runner,
		logger:      logger,
	}, nil
}

func (d *DockerRuntime) CreateImage(ctx context.Context, targetImageName string, payload dataobj.Payload) (string, error) {
	baseImageName := strings.TrimSpace(payload.Image)
	if baseImageName == "" && strings.TrimSpace(payload.Dockerfile) == "" {
		return "", fmt.Errorf("base image name must not be empty")
	}

	res, err := d.builder.Build(ctx, builderobj.BuildRequest{
		TargetImageName: targetImageName,
		OutputMode:      builderobj.OutputModeLocal,
		DevDir:          strings.TrimSpace(os.Getenv("QALL_DEV_DIR")),
		Payload:         payload,
	})

	if err != nil {
		return "", fmt.Errorf("failed to trigger image build: %w", err)
	}

	return res.ImageTag, nil
}

func (d *DockerRuntime) StartTask(ctx context.Context, imageTag string, args object.TaskRuntimeArgs) (string, error) {
	dataloaders := make([]runnerobj.DataloaderSpec, len(args.Dataloaders))

	for i, dl := range args.Dataloaders {
		dataloaders[i] = runnerobj.DataloaderSpec{
			Name:        dl.Name,
			Src:         dl.Src,
			Dst:         dl.Dst,
			Credentials: dl.Credentials,
		}
	}

	handle, err := d.runner.StartTask(ctx, runnerobj.StartTaskRequest{
		Name:                 args.Name,
		Image:                imageTag,
		WorkflowRunID:        args.WorkflowRunId,
		TaskRunID:            args.TaskRunId,
		TaskHash:             args.TaskHash,
		ArtifactHash:         args.ArtifactHash,
		HostBlockRegistryDir: args.HostBlockRegistryDir,
		Token:                args.Token,
		WorkerAddresses:      args.WorkerAddresses,
		EnvironmentVariables: args.EnvironmentVariables,
		Dataloaders:          dataloaders,
	})

	if err != nil {
		return "", err
	}

	return handle.ContainerID, nil
}

func (d *DockerRuntime) StartWorker(ctx context.Context, imageTag string, args object.WorkerRuntimeArgs) (string, error) {
	handle, err := d.runner.StartWorker(ctx, runnerobj.StartWorkerRequest{
		Name:                 args.Name,
		Image:                imageTag,
		TaskRunID:            args.TaskRunId,
		WorkerRunID:          args.WorkerRunId,
		WorkerHash:           args.WorkerHash,
		HostBlockRegistryDir: args.HostBlockRegistryDir,
		Token:                args.Token,
		Port:                 args.Port,
		EnvironmentVariables: args.EnvironmentVariables,
	})

	if err != nil {
		return "", err
	}

	return handle.ContainerID, nil
}

func (d *DockerRuntime) GetStatus(ctx context.Context, containerID string) (object.RuntimeStatus, error) {
	state, err := d.runner.GetState(ctx, containerID)

	if err != nil {
		return "", err
	}

	return mapRuntimeStatus(state.Status), nil
}

func (d *DockerRuntime) Stop(ctx context.Context, containerID string) error {
	return d.runner.Stop(ctx, containerID)
}

func (d *DockerRuntime) StopAll(ctx context.Context) error {
	return d.runner.StopAll(ctx)
}

func (d *DockerRuntime) Remove(ctx context.Context, containerID string) error {
	return d.runner.ClearTask(ctx, runnerobj.ClearTaskRequest{
		ContainerID: containerID,
	})
}

func (d *DockerRuntime) FinalizeTask(ctx context.Context, containerID, taskRunID string, succeeded bool) error {
	if !succeeded {
		d.logger.Info("keeping failed task container for debugging",
			slog.String("container_id", containerID),
			slog.String("task_run_id", taskRunID),
		)
		return nil
	}

	return d.runner.ClearTask(ctx, runnerobj.ClearTaskRequest{
		ContainerID: containerID,
		TaskRunID:   taskRunID,
	})
}

func (d *DockerRuntime) ReapTaskDataloaderVolumes(ctx context.Context, taskRunID string) error {
	return d.runner.ReapTaskVolumes(ctx, taskRunID)
}

func (d *DockerRuntime) ReapRunDataloaderVolumes(ctx context.Context, workflowRunID string) error {
	return d.runner.ReapWorkflowRunVolumes(ctx, workflowRunID)
}

func (d *DockerRuntime) RemoveDataloaderVolumes(ctx context.Context, workflowRunID string, names []string) error {
	return d.runner.RemoveWorkflowRunVolumes(ctx, workflowRunID, names)
}

func (d *DockerRuntime) Close() error {
	return errors.Join(
		d.runner.Close(),
		d.mobyBackend.Close(),
	)
}

func mapRuntimeStatus(st runnerobj.RuntimeStatus) object.RuntimeStatus {
	switch st {
	case runnerobj.StatusPending:
		return object.StatusPending
	case runnerobj.StatusRunning:
		return object.StatusRunning
	case runnerobj.StatusDone:
		return object.StatusDone
	case runnerobj.StatusError:
		return object.StatusError
	default:
		return object.StatusUnknown
	}
}
