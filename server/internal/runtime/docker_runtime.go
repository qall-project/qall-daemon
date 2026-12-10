package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"

	"github.com/qall-project/qall-builder/pkg/buildkit"
	buildercore "github.com/qall-project/qall-builder/pkg/core"
	"github.com/qall-project/qall-builder/pkg/dockerfile"
	builderobj "github.com/qall-project/qall-builder/pkg/object"
	"github.com/qall-project/qall-daemon/server/internal/object"
)

type Options struct {
	DaemonAddr          string
	DaemonGrpcPort      string
	BuildKitAddr        string
	MaxConcurrentBuilds int
	BuildGCInterval     time.Duration
	BuildGCKeepBytes    int64
}

type DockerRuntime struct {
	client      *client.Client
	bkBackend   *buildkit.Backend
	builder     *buildercore.Builder
	gcCancel    context.CancelFunc
	daemonAddr  string // full "host:port" endpoint used by task/worker containers
	networkName string
}

const HostSecretsDir = "/tmp/qall-secrets"
const HostSandboxDir = "/tmp/qall/unifs"

// dockerImageChecker checks whether a content-addressed image tag already exists
// in the local Docker daemon so qall-builder can skip redundant builds.
type dockerImageChecker struct {
	cli *client.Client
}

func (c dockerImageChecker) ImageExists(ctx context.Context, imageTag string) (bool, error) {
	_, err := c.cli.ImageInspect(ctx, imageTag)

	if err != nil {
		if errdefs.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}

	return true, nil
}

func mappingSandboxDir(workflowRunID string) (string, error) {
	if err := validateWorkflowRunID(workflowRunID); err != nil {
		return "", err
	}
	return filepath.Join(HostSandboxDir, workflowRunID), nil
}

func validateWorkflowRunID(id string) error {
	if id == "" {
		return fmt.Errorf("workflow_run_id is required to scope the task shared filesystem (/workdir) per workflow run")
	}
	if id == "." || id == ".." {
		return fmt.Errorf("workflow_run_id %q is not a valid run identifier", id)
	}
	if strings.ContainsAny(id, "/\\") {
		return fmt.Errorf("workflow_run_id %q must not contain path separators", id)
	}
	for _, r := range id {
		if r < 0x20 || r == 0x7f {
			return fmt.Errorf("workflow_run_id %q must not contain control characters", id)
		}
	}
	return nil
}

func NewDockerRuntime(ctx context.Context, opts Options) (*DockerRuntime, error) {
	cli, err := client.New(client.FromEnv)
	if err != nil {
		return nil, fmt.Errorf("failed to create docker client: %w", err)
	}

	bkBackend, err := buildkit.NewBackend(ctx, opts.BuildKitAddr)
	if err != nil {
		cli.Close()
		return nil, fmt.Errorf("failed to initialize buildkit backend: %w", err)
	}

	maxBuilds := opts.MaxConcurrentBuilds
	if maxBuilds <= 0 {
		maxBuilds = 4
	}
	gcInterval := opts.BuildGCInterval
	if gcInterval == 0 {
		gcInterval = 15 * time.Minute
	}

	builder, err := buildercore.NewBuilder(
		bkBackend,
		dockerfile.NewGenerator(),
		buildercore.Config{
			MaxConcurrency: maxBuilds,
			GCInterval:     gcInterval,
			GCKeepDuration: 24 * time.Hour,
			GCKeepBytes:    opts.BuildGCKeepBytes,
			ImageChecker:   dockerImageChecker{cli: cli},
		},
		slog.Default(),
	)
	if err != nil {
		bkBackend.Close()
		cli.Close()
		return nil, fmt.Errorf("failed to initialize qall-builder: %w", err)
	}

	networkName := "qall-network"
	networks, err := cli.NetworkList(ctx, client.NetworkListOptions{})
	if err != nil {
		bkBackend.Close()
		cli.Close()
		return nil, fmt.Errorf("error while listing networks: %w", err)
	}

	var networkID string
	for _, net := range networks.Items {
		if net.Name == networkName {
			networkID = net.ID
			break
		}
	}

	if networkID == "" {
		log.Printf("[Network] Build a docker network %s...\n", networkName)
		resp, err := cli.NetworkCreate(ctx, networkName, client.NetworkCreateOptions{
			Driver: "bridge",
		})
		if err != nil {
			bkBackend.Close()
			cli.Close()
			return nil, fmt.Errorf("error while building a docker network: %w", err)
		}
		networkID = resp.ID
	} else {
		log.Printf("docker network %s is already up.\n", networkName)
	}

	daemonAddr, containerized, err := resolveDaemonAddr(ctx, cli, networkID, opts.DaemonAddr)
	if err != nil {
		bkBackend.Close()
		cli.Close()
		return nil, fmt.Errorf("failed to resolve daemon address: %w", err)
	}

	if containerized {
		log.Printf("[Network] Connecting daemon (ID: %s) to the network %s...\n", daemonAddr, networkName)
		_, err = cli.NetworkConnect(ctx, networkID, client.NetworkConnectOptions{
			Container:      daemonAddr,
			EndpointConfig: &network.EndpointSettings{},
		})
		if err != nil && !strings.Contains(err.Error(), "already exists") {
			bkBackend.Close()
			cli.Close()
			return nil, fmt.Errorf("error while connecting: %w", err)
		}
	}

	grpcPort := opts.DaemonGrpcPort
	if grpcPort == "" {
		grpcPort = "50053"
	}

	gcCtx, gcCancel := context.WithCancel(context.Background())
	go builder.StartGCWorker(gcCtx)

	return &DockerRuntime{
		client:      cli,
		bkBackend:   bkBackend,
		builder:     builder,
		gcCancel:    gcCancel,
		daemonAddr:  fmt.Sprintf("%s:%s", daemonAddr, grpcPort),
		networkName: networkName,
	}, nil
}

func resolveDaemonAddr(ctx context.Context, cli *client.Client, networkID string, daemonAddr string) (addr string, containerized bool, err error) {
	if daemonAddr != "" {
		return daemonAddr, false, nil
	}

	hostname, err := os.Hostname()
	if err != nil {
		return "", false, fmt.Errorf("couldn't find hostname: %w", err)
	}

	if _, inspectErr := cli.ContainerInspect(ctx, hostname, client.ContainerInspectOptions{}); inspectErr == nil {
		log.Printf("[Network] Daemon is containerized (ID: %s).", hostname)
		return hostname, true, nil
	} else if !errdefs.IsNotFound(inspectErr) {
		return "", false, fmt.Errorf("failed to inspect own container %q: %w", hostname, inspectErr)
	}

	netw, err := cli.NetworkInspect(ctx, networkID, client.NetworkInspectOptions{})
	if err != nil {
		return "", false, fmt.Errorf("failed to inspect network %s: %w", networkID, err)
	}

	gateway, err := bridgeGatewayIP(&netw.Network)
	if err != nil {
		return "", false, fmt.Errorf("could not determine gateway IP of network %s: %w", networkID, err)
	}

	log.Printf("[Network] Daemon runs natively; task/worker containers will reach it via bridge gateway %s", gateway)
	return gateway, false, nil
}

func bridgeGatewayIP(netw *network.Inspect) (string, error) {
	for _, ipam := range netw.IPAM.Config {
		if ipam.Gateway.IsValid() {
			return ipam.Gateway.String(), nil
		}
	}
	return "", fmt.Errorf("no gateway configured")
}

// CreateImage delegates image construction to qall-builder, leveraging bounded concurrency,
// singleflight deduplication, local image caching, and optional raw Dockerfile overrides.
func (d *DockerRuntime) CreateImage(
	ctx context.Context,
	targetImageName string,
	payload builderobj.BuildPayload,
) (string, error) {
	res, err := d.builder.Build(ctx, builderobj.BuildRequest{
		TargetImageName: targetImageName,
		Payload:         payload,
		DevDir:          strings.TrimSpace(os.Getenv("QALL_DEV_DIR")),
		OutputMode:      builderobj.OutputModeLocal,
	})
	if err != nil {
		return "", fmt.Errorf("failed to build image %s: %w", targetImageName, err)
	}

	if res.Cached {
		log.Printf("[Docker-Build] Reusing cached image %s", res.ImageTag)
	} else {
		log.Printf("[Docker-Build] Built image %s (digest: %s)", res.ImageTag, res.ImageDigest)
	}

	return res.ImageTag, nil
}

func (d *DockerRuntime) StartTask(ctx context.Context, imageTag string, args object.TaskRuntimeArgs) (string, error) {
	if err := os.MkdirAll(HostSecretsDir, 0700); err != nil {
		return "", fmt.Errorf("failed to create secrets directory: %w", err)
	}

	tokenFilename := fmt.Sprintf("%s.token", args.TaskRunId)
	tokenPath := filepath.Join(HostSecretsDir, tokenFilename)

	if err := os.WriteFile(tokenPath, []byte(args.Token), 0400); err != nil {
		return "", fmt.Errorf("failed to write token to RAM: %w", err)
	}

	hasDataloaders := len(args.Dataloaders) > 0
	dataloadersPath := filepath.Join(HostSecretsDir, fmt.Sprintf("%s.dataloaders.json", args.TaskRunId))

	cleanupSecrets := func() {
		os.Remove(tokenPath)
		if hasDataloaders {
			os.Remove(dataloadersPath)
		}
	}

	if hasDataloaders {
		dataloadersJSON, err := marshalDataloadersSecrets(args.Dataloaders)
		if err != nil {
			os.Remove(tokenPath)
			return "", fmt.Errorf("failed to serialize dataloader secrets: %w", err)
		}

		if err := os.WriteFile(dataloadersPath, dataloadersJSON, 0400); err != nil {
			os.Remove(tokenPath)
			return "", fmt.Errorf("failed to write dataloader secrets: %w", err)
		}
	}

	workerRegistryDir := "/registry"
	workerTokenPath := "/run/secrets/qall_token"
	workerDataloadersPath := "/run/secrets/qall_dataloaders"
	taskSandboxDir := "/workdir"

	sandboxHostDir, err := mappingSandboxDir(args.WorkflowRunId)
	if err != nil {
		cleanupSecrets()
		return "", fmt.Errorf("failed to resolve task sandbox directory: %w", err)
	}
	if err := os.MkdirAll(sandboxHostDir, 0777); err != nil {
		cleanupSecrets()
		return "", fmt.Errorf("failed to create task sandbox directory %s: %w", sandboxHostDir, err)
	}

	mounts := []mount.Mount{
		{
			Type:     mount.TypeBind,
			Source:   args.HostBlockRegistryDir,
			Target:   workerRegistryDir,
			ReadOnly: true,
		},
		{
			Type:     mount.TypeBind,
			Source:   tokenPath,
			Target:   workerTokenPath,
			ReadOnly: true,
		},
		{
			Type:     mount.TypeBind,
			Source:   sandboxHostDir,
			Target:   taskSandboxDir,
			ReadOnly: false,
		},
	}

	if hasDataloaders {
		mounts = append(mounts, mount.Mount{
			Type:     mount.TypeBind,
			Source:   dataloadersPath,
			Target:   workerDataloadersPath,
			ReadOnly: true,
		})

		for _, src := range dataloaderFileSources(args.Dataloaders) {
			mounts = append(mounts, mount.Mount{
				Type:     mount.TypeBind,
				Source:   src,
				Target:   src,
				ReadOnly: true,
			})
		}
	}

	cmd := []string{
		"uv", "run", "qall", "task", "run",
		args.TaskHash, args.TaskRunId,
		"--block-registry", workerRegistryDir,
	}

	if args.ArtifactHash != "" {
		cmd = append(cmd, "--artifact-hash", args.ArtifactHash)
	}

	for _, wa := range args.WorkerAddresses {
		cmd = append(cmd, "--worker-address", wa)
	}

	envVariables := []string{
		"PYTHONUNBUFFERED=1",
		fmt.Sprintf("QALL_DAEMON_ADDRESS=%s", d.daemonAddr),
		fmt.Sprintf("QALL_TOKEN_PATH=%s", workerTokenPath),
		fmt.Sprintf("QALL_WORKFLOW_RUN_ID=%s", args.WorkflowRunId),
	}

	if hasDataloaders {
		envVariables = append(envVariables, fmt.Sprintf("QALL_DATALOADERS_PATH=%s", workerDataloadersPath))
	}

	for key, value := range args.EnvironmentVariables {
		envVariables = append(envVariables, fmt.Sprintf("%s=%s", key, value))
	}

	resp, err := d.client.ContainerCreate(ctx, client.ContainerCreateOptions{
		Name: args.Name,
		Config: &container.Config{
			Image: imageTag,
			Env:   envVariables,
			Cmd:   cmd,
		},
		HostConfig: &container.HostConfig{
			Mounts:      mounts,
			NetworkMode: container.NetworkMode(d.networkName),
		},
	})
	if err != nil {
		cleanupSecrets()
		return "", fmt.Errorf("failed to create task container: %w", err)
	}

	if _, err := d.client.ContainerStart(ctx, resp.ID, client.ContainerStartOptions{}); err != nil {
		cleanupSecrets()
		return "", fmt.Errorf("failed to start task container: %w", err)
	}

	log.Printf("[Docker-Task] Container %s started for TaskRun %s", resp.ID[:8], args.TaskRunId)
	return resp.ID, nil
}

func (d *DockerRuntime) StartWorker(ctx context.Context, imageTag string, args object.WorkerRuntimeArgs) (string, error) {
	if err := os.MkdirAll(HostSecretsDir, 0700); err != nil {
		return "", fmt.Errorf("failed to create secrets directory: %w", err)
	}

	tokenFilename := fmt.Sprintf("%s.token", args.WorkerRunId)
	tokenPath := filepath.Join(HostSecretsDir, tokenFilename)

	if err := os.WriteFile(tokenPath, []byte(args.Token), 0400); err != nil {
		return "", fmt.Errorf("failed to write token to RAM: %w", err)
	}

	workerRegistryDir := "/registry"
	workerTokenPath := "/run/secrets/qall_token"

	mounts := []mount.Mount{
		{
			Type:     mount.TypeBind,
			Source:   args.HostBlockRegistryDir,
			Target:   workerRegistryDir,
			ReadOnly: true,
		},
		{
			Type:     mount.TypeBind,
			Source:   tokenPath,
			Target:   workerTokenPath,
			ReadOnly: true,
		},
	}

	cmd := []string{
		"uv", "run", "qall", "worker", "run",
		args.WorkerHash,
		"--block-registry", workerRegistryDir,
		"--port", args.Port,
	}

	envVariables := []string{
		"PYTHONUNBUFFERED=1",
		fmt.Sprintf("TASK_RUN_ID=%s", args.TaskRunId),
		fmt.Sprintf("QALL_TOKEN_PATH=%s", workerTokenPath),
		fmt.Sprintf("QALL_DAEMON_ADDRESS=%s", d.daemonAddr),
	}

	for key, value := range args.EnvironmentVariables {
		envVariables = append(envVariables, fmt.Sprintf("%s=%s", key, value))
	}

	resp, err := d.client.ContainerCreate(ctx, client.ContainerCreateOptions{
		Name: args.Name,
		Config: &container.Config{
			Image: imageTag,
			Env:   envVariables,
			Cmd:   cmd,
		},
		HostConfig: &container.HostConfig{
			Mounts:      mounts,
			NetworkMode: container.NetworkMode(d.networkName),
		},
	})
	if err != nil {
		os.Remove(tokenPath)
		return "", fmt.Errorf("failed to create worker container: %w", err)
	}

	if _, err := d.client.ContainerStart(ctx, resp.ID, client.ContainerStartOptions{}); err != nil {
		os.Remove(tokenPath)
		return "", fmt.Errorf("failed to start worker container: %w", err)
	}

	log.Printf("[Docker-Worker] Container %s started for TaskRun %s", resp.ID[:8], args.TaskRunId)
	return resp.ID, nil
}

func (d *DockerRuntime) GetStatus(ctx context.Context, containerID string) (object.RuntimeStatus, error) {
	inspect, err := d.client.ContainerInspect(ctx, containerID, client.ContainerInspectOptions{})
	if err != nil {
		if errdefs.IsNotFound(err) {
			return object.StatusUnknown, nil
		}
		return "", err
	}

	state := inspect.Container.State
	if state == nil {
		return object.StatusUnknown, fmt.Errorf("could not retrieve container state")
	}

	switch state.Status {
	case "running", "restarting":
		return object.StatusRunning, nil
	case "created", "paused":
		return object.StatusPending, nil
	case "exited":
		if state.ExitCode == 0 {
			return object.StatusDone, nil
		}
		return object.StatusError, nil
	default:
		return object.StatusError, nil
	}
}

func (r *DockerRuntime) Stop(ctx context.Context, containerID string) error {
	timeout := 10
	if _, err := r.client.ContainerStop(
		ctx,
		containerID,
		client.ContainerStopOptions{Timeout: &timeout},
	); err != nil {
		if errdefs.IsNotFound(err) {
			return nil
		}
		return err
	}
	return nil
}

func (d *DockerRuntime) StopAll(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	containers, err := d.client.ContainerList(ctx, client.ContainerListOptions{})
	if err != nil {
		return fmt.Errorf("failed to list containers: %w", err)
	}

	var firstErr error
	for _, c := range containers.Items {
		for _, name := range c.Names {
			if strings.HasPrefix(name, "/qall-task-") || strings.HasPrefix(name, "/qall-worker-") {
				log.Printf("[Daemon-Shutdown] Stopping container %s", name)
				if err := d.Stop(ctx, c.ID); err != nil {
					log.Printf("[Daemon-Shutdown] Failed to stop container %s: %v", name, err)
					if firstErr == nil {
						firstErr = err
					}
				}
				break
			}
		}
	}

	return firstErr
}

func (d *DockerRuntime) Close() error {
	if d.gcCancel != nil {
		d.gcCancel()
	}
	if d.bkBackend != nil {
		_ = d.bkBackend.Close()
	}
	return d.client.Close()
}

func marshalDataloadersSecrets(specs []object.DataloaderSpec) ([]byte, error) {
	secrets := make(map[string]map[string]any, len(specs))
	for _, spec := range specs {
		entry := make(map[string]any, 3)
		entry["src"] = spec.Src
		entry["dst"] = spec.Dst
		if spec.Credentials == nil {
			entry["creds"] = map[string]string{}
		} else {
			entry["creds"] = spec.Credentials
		}
		secrets[spec.Name] = entry
	}
	return json.Marshal(secrets)
}

func dataloaderFileSources(specs []object.DataloaderSpec) []string {
	var sources []string
	seen := make(map[string]bool)
	for _, spec := range specs {
		src := strings.TrimSpace(spec.Src)
		if src == "" {
			continue
		}
		var hostPath string
		switch {
		case strings.HasPrefix(src, "file://"):
			hostPath = strings.TrimPrefix(src, "file://")
		case strings.Contains(src, "://"):
			continue
		default:
			hostPath = src
		}
		hostPath = filepath.Clean(hostPath)
		if !filepath.IsAbs(hostPath) || seen[hostPath] {
			continue
		}
		seen[hostPath] = true
		sources = append(sources, hostPath)
	}
	return sources
}
