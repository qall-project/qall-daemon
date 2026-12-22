package runtime

import (
	"context"

	runnerobj "github.com/qall-project/qall-runner/pkg/object"

	"github.com/qall-project/qall-daemon/server/internal/object"
)

// Re-export dataloader error types and sentinels from qall-runner so the gRPC
// layer keeps mapping errors.Is / errors.As without import churn.
type DataloaderMountError = runnerobj.DataloaderMountError

var (
	ErrDataloaderDependencyMissing = runnerobj.ErrDataloaderDependencyMissing
	ErrDataloaderMountFailed       = runnerobj.ErrDataloaderMountFailed
	ErrDataloaderTimeout           = runnerobj.ErrDataloaderTimeout
)

type Runtime interface {
	CreateImage(ctx context.Context, targetImageName, baseImageName, qallVersion string, requirements []string) (string, error)
	StartTask(ctx context.Context, image string, args object.TaskRuntimeArgs) (string, error)
	GetStatus(ctx context.Context, containerID string) (object.RuntimeStatus, error)
	StartWorker(ctx context.Context, image string, args object.WorkerRuntimeArgs) (string, error)
	Stop(ctx context.Context, id string) error
	StopAll(ctx context.Context) error
	Remove(ctx context.Context, containerID string) error
	FinalizeTask(ctx context.Context, containerID, taskRunID string, succeeded bool) error
	ReapTaskDataloaderVolumes(ctx context.Context, taskRunID string) error
	ReapRunDataloaderVolumes(ctx context.Context, workflowRunID string) error
	RemoveDataloaderVolumes(ctx context.Context, workflowRunID string, names []string) error
	Close() error
}
