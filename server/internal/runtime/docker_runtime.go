package runtime

import (
	"context"
<<<<<<< HEAD
	"crypto/sha256"
	"encoding/hex"
=======
	"encoding/json"
>>>>>>> 85e6b2f (feat(build): move to qall-builder)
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

// validateSimpleToken rejects whitespace and control characters in Dockerfile
// tokens like baseImageName and qallVersion so they cannot inject instructions.
func validateSimpleToken(field, val string, allowEmpty bool) error {
	if val == "" {
		if allowEmpty {
			return nil
		}
		return fmt.Errorf("%s must not be empty", field)
	}
	for _, r := range val {
		if r <= 0x20 || r == 0x7f {
			return fmt.Errorf("%s %q must not contain whitespace or control characters", field, val)
		}
	}
	return nil
}

// shellQuoteSingle wraps value in POSIX single quotes ('...'), escaping any
// embedded single quote as '\”. Inside POSIX sh single quotes, characters
// such as >=, <, $, `, ;, | and & are completely literal.
func shellQuoteSingle(value string) string {
	return "'" + strings.ReplaceAll(value, "'", `'\''`) + "'"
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
<<<<<<< HEAD
	baseImageName = strings.TrimSpace(baseImageName)
	qallVersion = strings.TrimSpace(qallVersion)

	if err := validateSimpleToken("base image name", baseImageName, false); err != nil {
		return "", err
	}
	if err := validateSimpleToken("qall version", qallVersion, true); err != nil {
		return "", err
	}

	qallSource := strings.TrimSpace(os.Getenv("QALL_DEV_DIR"))

	hashInput := fmt.Sprintf(
		"%s|qall:%s|%s",
		baseImageName,
		qallVersion,
		strings.Join(requirements, "|"),
	)

	// When a local qall SDK dev dir is configured, its content becomes part of
	// the image cache key so that any local change triggers a rebuild instead
	// of silently reusing a stale image built from the previous source.
	if qallSource != "" {
		fingerprint, err := hashDirContent(qallSource)
		if err != nil {
			return "", fmt.Errorf("failed to fingerprint qall dev dir %q: %w", qallSource, err)
		}
		hashInput = fmt.Sprintf("%s|dev:%x", hashInput, fingerprint)
	}

	hash := sha256.Sum256([]byte(hashInput))
	imageTag := fmt.Sprintf(
		"%s:%s",
		targetImageName,
		hex.EncodeToString(hash[:])[:16],
	)

	// singleflight ensures only one execution runs for the same imageTag at a time
	_, err, _ := d.buildGroup.Do(imageTag, func() (interface{}, error) {
		if _, err := d.client.ImageInspect(ctx, imageTag); err == nil {
			log.Printf(
				"[Docker-Build] Image %s already exists. Skipping build.",
				imageTag,
			)
			return nil, nil
		}

		log.Printf(
			"[Docker-Build] Building new image %s with base %s, qall %s and deps: %s",
			imageTag,
			baseImageName,
			qallVersion,
			requirements,
		)

		dockerfile := taskImageDockerfile(baseImageName, qallVersion, qallSource, requirements)

		if qallSource != "" {
			log.Printf(
				"[Docker-Build] Installing qall from local dev dir %s (lockfile-constrained)",
				qallSource,
			)
		} else {
			log.Printf(
				"[Docker-Build] Installing qall%s from PyPI (unpinned: no lockfile is available on this path)",
				qallVersionArg(qallVersion),
			)
		}

		buildCtx, err := createBuildContext(dockerfile, qallSource)
		if err != nil {
			return nil, fmt.Errorf("failed to create build context: %w", err)
		}

		resp, err := d.client.ImageBuild(ctx, buildCtx, client.ImageBuildOptions{
			Tags:    []string{imageTag},
			Remove:  true,
			Version: build.BuilderBuildKit,
		})
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()

		// Parse the Docker stream to surface actual build errors (e.g., uv install failures)
		if err := jsonmessage.DisplayJSONMessagesStream(resp.Body, io.Discard, 0, false, nil); err != nil {
			return nil, fmt.Errorf("docker build failed: %w", err)
		}

		log.Printf("[Docker-Build] Image %s built successfully.", imageTag)
		return nil, nil
=======
	res, err := d.builder.Build(ctx, builderobj.BuildRequest{
		TargetImageName: targetImageName,
		Payload:         payload,
		DevDir:          strings.TrimSpace(os.Getenv("QALL_DEV_DIR")),
		OutputMode:      builderobj.OutputModeLocal,
>>>>>>> 85e6b2f (feat(build): move to qall-builder)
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

// taskImageDockerfile renders the Dockerfile of a task/worker image.
//
// In the dev-dir branch (QALL_DEV_DIR), the SDK's locked dependency set is
// exported from its uv.lock and used as install constraints, so the image
// resolves exactly the locked versions instead of floating to the latest
// PyPI releases at build time. Unpinned drift already broke task containers
// twice: py-cid 0.6.0 changed CID stringification and qall-daemon-client
// 0.1.14 changed a protobuf field type, while the client-side environments
// stayed on the lock — task verification then failed against every block
// written by the client.
//
// The PyPI branch has no lockfile to source constraints from and stays
// floating by design; the --with requirements are user-specified per-task
// extras and float as well.
func taskImageDockerfile(baseImageName, qallVersion, qallSource string, requirements []string) string {
	var dockerfile strings.Builder

	dockerfile.WriteString(fmt.Sprintf("FROM %s\n", baseImageName))
	dockerfile.WriteString("WORKDIR /qall-workspace\n")
	dockerfile.WriteString("RUN apt-get update && apt-get install -y curl ca-certificates && rm -rf /var/lib/apt/lists/*\n")
	dockerfile.WriteString("ADD https://astral.sh/uv/install.sh /uv-install.sh\n")
	dockerfile.WriteString("RUN sh /uv-install.sh && rm /uv-install.sh\n")
	dockerfile.WriteString("ENV PATH=\"/root/.local/bin:$PATH\"\n")

	toolInstall := ""

	if qallSource != "" {
		dockerfile.WriteString("COPY qall /qall-workspace/qall\n")
		dockerfile.WriteString(
			"RUN uv export --project /qall-workspace/qall --frozen --format requirements-txt" +
				" --no-hashes --no-dev --no-emit-workspace > /qall-constraints.txt\n",
		)
		toolInstall = "RUN uv tool install /qall-workspace/qall --python 3.13 --constraints /qall-constraints.txt"
	} else {
		toolInstall = fmt.Sprintf(
			"RUN uv tool install %s --python 3.13",
			shellQuoteSingle("qall"+qallVersionArg(qallVersion)),
		)
	}

	var quotedReqs []string
	for _, reqGroup := range requirements {
		safeRequirements := strings.ReplaceAll(reqGroup, "\n", " ")
		safeRequirements = strings.ReplaceAll(safeRequirements, "\r", " ")

		for _, req := range strings.Fields(safeRequirements) {
			quotedReqs = append(quotedReqs, shellQuoteSingle(req))
		}
	}

	if len(quotedReqs) > 0 {
		// Fold each single-quoted requirement into the tool install as a
		// --with dep so per-task packages land in the uv tool venv and PEP 508
		// operators (>=, <, !=) cannot be parsed as shell redirections or
		// injections.

		// Temporary fix to allow the import and use of opencv in an example workflow
		dockerfile.WriteString("RUN apt-get update && apt-get install -y libgl1 libglib2.0-0 && rm -rf /var/lib/apt/lists/*\n")

		for _, qReq := range quotedReqs {
			toolInstall += " --with " + qReq
		}
	}

	dockerfile.WriteString("RUN uv python install 3.13\n")
	dockerfile.WriteString(toolInstall + "\n")

	return dockerfile.String()
}

func (d *DockerRuntime) StartTask(ctx context.Context, imageTag string, args object.TaskRuntimeArgs) (string, error) {
	if err := os.MkdirAll(HostSecretsDir, 0700); err != nil {
		return "", fmt.Errorf("failed to create secrets directory: %w", err)
	}

	tokenFilename := fmt.Sprintf("%s.token", args.TaskRunId)
	tokenPath := filepath.Join(HostSecretsDir, tokenFilename)

	if err := os.WriteFile(tokenPath, []byte(args.Token), 0400); err != nil {
		return "", fmt.Errorf("failed to write token file: %w", err)
	}

	hasDataloaders := len(args.Dataloaders) > 0

	cleanupSecrets := func() {
<<<<<<< HEAD
		_ = os.Remove(tokenPath)
=======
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
>>>>>>> 85e6b2f (feat(build): move to qall-builder)
	}

	workerRegistryDir := "/registry"
	workerTokenPath := "/run/secrets/qall_token"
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

<<<<<<< HEAD
	// Dataloaders are real kernel mounts: remote object-storage sources get a
	// dynamically created per-task Docker volume backed by the rclone volume
	// plugin, mounted read-write at "/"+dst (dst="my_bucket" -> /my_bucket).
	// file:// and bare absolute sources are bind-mounted read-only at "/"+dst
	// too (same dst contract, no FUSE and no credentials). Every volume created
	// here is rolled back if the container cannot be created or started, so a
	// failed task never leaks a volume.
	var dataloaderVolumes []string

	if hasDataloaders {
		dataloaderMounts, err := d.dataloaderMounts(ctx, args.WorkflowRunId, args.TaskRunId, args.Dataloaders)
		if err != nil {
			cleanupSecrets()
			return "", err
=======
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
>>>>>>> 85e6b2f (feat(build): move to qall-builder)
		}

		mounts = append(mounts, dataloaderMounts...)
		dataloaderVolumes = volumeMountSources(dataloaderMounts)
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

<<<<<<< HEAD
=======
	if hasDataloaders {
		envVariables = append(envVariables, fmt.Sprintf("QALL_DATALOADERS_PATH=%s", workerDataloadersPath))
	}

	for key, value := range args.EnvironmentVariables {
		envVariables = append(envVariables, fmt.Sprintf("%s=%s", key, value))
	}

>>>>>>> 85e6b2f (feat(build): move to qall-builder)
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
		d.removeDataloaderVolumesBestEffort(ctx, dataloaderVolumes)

		if dlErr := containerDataloaderError("container-create", err, dataloaderVolumes); dlErr != nil {
			return "", dlErr
		}

		return "", fmt.Errorf("failed to create task container: %w", err)
	}

	if _, err := d.client.ContainerStart(ctx, resp.ID, client.ContainerStartOptions{}); err != nil {
		cleanupSecrets()
		// Remove the unstarted container before rolling back its volumes;
		// otherwise Docker keeps mount references and rejects VolumeRemove
		// with 409 Conflict ("volume is in use").
		d.removeContainerBestEffort(ctx, resp.ID)
		d.removeDataloaderVolumesBestEffort(ctx, dataloaderVolumes)

		if dlErr := containerDataloaderError("container-start", err, dataloaderVolumes); dlErr != nil {
			return "", dlErr
		}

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
		return "", fmt.Errorf("failed to write token file: %w", err)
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

<<<<<<< HEAD
	containerName := args.Name

	// Place user-supplied environment variables first so reserved runtime
	// variables below always win in case of duplicate keys.
	envVariables := make([]string, 0, len(args.EnvironmentVariables)+4)
	for key, value := range args.EnvironmentVariables {
		key = strings.TrimSpace(key)
		if key == "" || strings.ContainsAny(key, "=\r\n") {
			continue
		}
		value = strings.ReplaceAll(strings.ReplaceAll(value, "\r", ""), "\n", "")
		envVariables = append(envVariables, fmt.Sprintf("%s=%s", key, value))
	}

	envVariables = append(
		envVariables,
=======
	envVariables := []string{
>>>>>>> 85e6b2f (feat(build): move to qall-builder)
		"PYTHONUNBUFFERED=1",
		fmt.Sprintf("TASK_RUN_ID=%s", args.TaskRunId),
		fmt.Sprintf("QALL_TOKEN_PATH=%s", workerTokenPath),
		fmt.Sprintf("QALL_DAEMON_ADDRESS=%s", d.daemonAddr),
<<<<<<< HEAD
	)
=======
	}

	for key, value := range args.EnvironmentVariables {
		envVariables = append(envVariables, fmt.Sprintf("%s=%s", key, value))
	}
>>>>>>> 85e6b2f (feat(build): move to qall-builder)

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
<<<<<<< HEAD
		_ = os.Remove(tokenPath)
=======
		os.Remove(tokenPath)
>>>>>>> 85e6b2f (feat(build): move to qall-builder)
		return "", fmt.Errorf("failed to create worker container: %w", err)
	}

	if _, err := d.client.ContainerStart(ctx, resp.ID, client.ContainerStartOptions{}); err != nil {
<<<<<<< HEAD
		_ = os.Remove(tokenPath)
		d.removeContainerBestEffort(ctx, resp.ID)
=======
		os.Remove(tokenPath)
>>>>>>> 85e6b2f (feat(build): move to qall-builder)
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

<<<<<<< HEAD
// createBuildContext produces the tar stream handed to the Docker build API.
// It always contains the Dockerfile and, when a local qall SDK dev dir is
// configured, also the SDK sources rooted at `qall/` in the context so the
// generated Dockerfile can `COPY qall /qall-workspace/qall`.
func createBuildContext(dockerfile string, devDir string) (io.Reader, error) {
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)

	hdr := &tar.Header{
		Name:    "Dockerfile",
		Mode:    0644,
		Size:    int64(len(dockerfile)),
		ModTime: time.Now(),
	}

	if err := tw.WriteHeader(hdr); err != nil {
		return nil, err
	}

	if _, err := tw.Write([]byte(dockerfile)); err != nil {
		return nil, err
	}

	if devDir != "" {
		if err := addDirToTar(tw, devDir, "qall"); err != nil {
			return nil, err
		}
	}

	if err := tw.Close(); err != nil {
		return nil, err
	}

	return &buf, nil
}

// addDirToTar recursively writes the files of dir into tw, prefixing every
// entry with prefix. Noise (VCS metadata, caches, bytecode) is skipped.
func addDirToTar(tw *tar.Writer, dir string, prefix string) error {
	return filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}

		if rel == "." {
			return nil
		}

		if entry.IsDir() {
			if shouldSkipDevPath(rel) {
				return filepath.SkipDir
			}
			return nil
		}

		if !entry.Type().IsRegular() || shouldSkipDevPath(rel) {
			return nil
		}

		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}

		info, err := entry.Info()
		if err != nil {
			return err
		}

		hdr := &tar.Header{
			Name:    filepath.ToSlash(filepath.Join(prefix, rel)),
			Mode:    int64(info.Mode().Perm()),
			Size:    int64(len(data)),
			ModTime: info.ModTime(),
		}

		if err := tw.WriteHeader(hdr); err != nil {
			return err
		}

		_, err = tw.Write(data)
		return err
	})
}

// shouldSkipDevPath reports whether a path inside the local qall SDK dev dir
// should be excluded from the build context and cache fingerprint (VCS
// metadata, virtualenvs, caches and compiled bytecode).
func shouldSkipDevPath(rel string) bool {
	name := filepath.Base(rel)

	switch name {
	case ".git", ".venv", "__pycache__", ".pytest_cache", ".mypy_cache", ".ruff_cache":
		return true
	}

	return strings.HasSuffix(name, ".pyc")
}

// hashDirContent returns a stable sha256 over the paths and contents of every
// regular file in dir (excluding build-noise directories), so any local change
// to the qall SDK yields a new fingerprint and thus a new runtime image tag.
func hashDirContent(dir string) ([]byte, error) {
	h := sha256.New()

	err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}

		if rel == "." {
			return nil
		}

		if entry.IsDir() {
			if shouldSkipDevPath(rel) {
				return filepath.SkipDir
			}
			return nil
		}

		if !entry.Type().IsRegular() || shouldSkipDevPath(rel) {
			return nil
		}

		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}

		h.Write([]byte(rel))
		h.Write([]byte{0})
		h.Write(data)
		h.Write([]byte{0})
		return nil
	})
	if err != nil {
		return nil, err
	}

	return h.Sum(nil), nil
}

// qallVersionArg returns the version pin suffix for installing `qall`, i.e.
// `==<version>` when a version is provided and an empty string when it is not.
func qallVersionArg(qallVersion string) string {
	if qallVersion == "" {
		return ""
	}

	return fmt.Sprintf("==%s", qallVersion)
}

// removeContainerBestEffort force-removes a container that failed to start so
// neither the dead container nor its volume mount references are leaked.
func (d *DockerRuntime) removeContainerBestEffort(ctx context.Context, containerID string) {
	if d.client == nil || containerID == "" {
		return
	}

	opCtx, cancel := context.WithTimeout(context.Background(), dataloaderOpTimeout)
	defer cancel()

	if _, err := d.client.ContainerRemove(opCtx, containerID, client.ContainerRemoveOptions{Force: true}); err != nil && !errdefs.IsNotFound(err) {
		log.Printf("[Docker] Failed to remove unstarted container %s: %v", containerID, err)
=======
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
>>>>>>> 85e6b2f (feat(build): move to qall-builder)
	}
}

<<<<<<< HEAD
// removeDataloaderVolumesBestEffort removes the volumes a task created when the
// container fails to be created or started. Failures are only logged: the run's
// reaper sweeps leftovers anyway.
func (d *DockerRuntime) removeDataloaderVolumesBestEffort(ctx context.Context, volumeNames []string) {
	for _, volName := range volumeNames {
		if err := d.removeDataloaderVolume(ctx, volName); err != nil {
			log.Printf("[Dataloader] Failed to roll back volume %s: %v", volName, err)
		}
=======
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
>>>>>>> 85e6b2f (feat(build): move to qall-builder)
	}
}

// Remove deletes a container so Docker releases its volume references and
// dataloader volumes can be reaped. A missing container is not an error.
func (d *DockerRuntime) Remove(ctx context.Context, containerID string) error {
	if d.client == nil || containerID == "" {
		return nil
	}

	opCtx, cancel := context.WithTimeout(ctx, dataloaderOpTimeout)
	defer cancel()

	if _, err := d.client.ContainerRemove(
		opCtx,
		containerID,
		client.ContainerRemoveOptions{Force: true},
	); err != nil {
		if errdefs.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("failed to remove container %s: %w", containerID, err)
	}

	return nil
}

// FinalizeTask cleans up a finished task container and its per-task resources.
//
//   - On success (succeeded == true): removes the container, deletes its token
//     file, and reaps its dataloader volumes immediately.
//   - On failure (succeeded == false): keeps the container (and its volumes)
//     intact on the host so you can inspect it with `docker logs`.
func (d *DockerRuntime) FinalizeTask(ctx context.Context, containerID, taskRunID string, succeeded bool) error {
	if !succeeded {
		log.Printf("[Docker-Task] Keeping failed container %s (task %s) for debugging", containerID, taskRunID)
		return nil
	}

	if err := d.Remove(ctx, containerID); err != nil {
		return err
	}

	if taskRunID != "" {
		_ = os.Remove(filepath.Join(HostSecretsDir, fmt.Sprintf("%s.token", taskRunID)))
	}

	return d.ReapTaskDataloaderVolumes(ctx, taskRunID)
}
