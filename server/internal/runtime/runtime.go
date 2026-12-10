package runtime

import (
	"context"

	builderobj "github.com/qall-project/qall-builder/pkg/object"
	"github.com/qall-project/qall-daemon/server/internal/object"
)

type Runtime interface {
	CreateImage(ctx context.Context, targetImageName string, payload builderobj.BuildPayload) (string, error)
	StartTask(ctx context.Context, image string, args object.TaskRuntimeArgs) (string, error)
	GetStatus(ctx context.Context, containerID string) (object.RuntimeStatus, error)
	StartWorker(ctx context.Context, image string, args object.WorkerRuntimeArgs) (string, error)
	Stop(ctx context.Context, id string) error
	StopAll(ctx context.Context) error
	Close() error
}
