package runtime

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/containerd/errdefs"
	"github.com/docker/docker/pkg/jsonmessage"
	"github.com/moby/moby/api/types/build"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
	"golang.org/x/sync/singleflight"

	"github.com/qall-project/qall-daemon/server/internal/object"
)

type Options struct {
	DaemonAddr     string
	DaemonGrpcPort string
}

type DockerRuntime struct {
	client      *client.Client
	daemonAddr  string // full "host:port" endpoint used by task/worker containers
	networkName string
	buildGroup  singleflight.Group
}

const HostSecretsDir = "/tmp/qall-secrets"
const HostSandboxDir = "/tmp/qall/unifs"

// mappingSandboxDir returns the host directory backing the shared filesystem
// (/workdir) of a task container, scoped to its workflow run:
// <HostSandboxDir>/<workflow_run_id>. The run id is mandatory — the daemon
// never runs a task with the shared unifs mounted directly at HostSandboxDir —
// so an empty or unsafe id is rejected with an error.
func mappingSandboxDir(workflowRunID string) (string, error) {
	if err := validateWorkflowRunID(workflowRunID); err != nil {
		return "", err
	}
	return filepath.Join(HostSandboxDir, workflowRunID), nil
}

// validateWorkflowRunID ensures the run id is safe to use as a single path
// component. The daemon turns it into a bind-mount source, so it must not be
// able to escape the sandbox root (absolutes, "..", separators) and must not
// contain control characters.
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

	networkName := "qall-network"

	networks, err := cli.NetworkList(ctx, client.NetworkListOptions{})

	if err != nil {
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
			cli.Close()
			return nil, fmt.Errorf("error while building a docker network: %w", err)
		}

		networkID = resp.ID
	} else {
		log.Printf("docker network %s is already up.\n", networkName)
	}

	daemonAddr, containerized, err := resolveDaemonAddr(ctx, cli, networkID, opts.DaemonAddr)

	if err != nil {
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
			cli.Close()
			return nil, fmt.Errorf("error while connecting: %w", err)
		}
	}

	grpcPort := opts.DaemonGrpcPort
	if grpcPort == "" {
		grpcPort = "50053"
	}

	return &DockerRuntime{
		client:      cli,
		daemonAddr:  fmt.Sprintf("%s:%s", daemonAddr, grpcPort),
		networkName: networkName,
	}, nil
}

// resolveDaemonAddr determines the address task/worker containers should use to reach the daemon
func resolveDaemonAddr(ctx context.Context, cli *client.Client, networkID string, daemonAddr string) (addr string, containerized bool, err error) {
	// if daemonAddr is set, overrides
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

	// Native host execution: resolve the gateway IP of the bridge network.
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

// bridgeGatewayIP returns the first configured gateway of a docker network
func bridgeGatewayIP(netw *network.Inspect) (string, error) {
	for _, ipam := range netw.IPAM.Config {
		if ipam.Gateway.IsValid() {
			return ipam.Gateway.String(), nil
		}
	}

	return "", fmt.Errorf("no gateway configured")
}

func (d *DockerRuntime) CreateImage(
	ctx context.Context,
	targetImageName string,
	baseImageName string,
	qallVersion string,
	requirements []string,
) (string, error) {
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
	})

	if err != nil {
		return "", fmt.Errorf("failed to trigger image build: %w", err)
	}

	return imageTag, nil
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
		_ = os.Remove(tokenPath)
	}

	workerRegistryDir := "/registry"
	workerTokenPath := "/run/secrets/qall_token"
	taskSandboxDir := "/workdir"

	// Resolve and provision the per-workflow-run shared filesystem (unifs)
	// directory: every task of a run shares /workdir bound to
	// /tmp/qall/unifs/<workflow_run_id>. The run id is mandatory — the daemon
	// never mounts HostSandboxDir directly. The qall client bind-mounts
	// /tmp/qall/unifs 1:1 from the host into the (containerized) daemon, so the
	// directory created here is the same host path the workflow run's files
	// live on. Bind sources must already exist before ContainerCreate, hence
	// the MkdirAll.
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
			ReadOnly: false, // Explicitly false for read-write access
		},
	}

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
		// Forwarded by the qall SDK inside the task container so child
		// task submissions carry the same run id and stay in the same
		// per-workflow-run unifs sandbox.
		fmt.Sprintf("QALL_WORKFLOW_RUN_ID=%s", args.WorkflowRunId),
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
		"PYTHONUNBUFFERED=1",
		fmt.Sprintf("TASK_RUN_ID=%s", args.TaskRunId),
		fmt.Sprintf("QALL_TOKEN_PATH=%s", workerTokenPath),
		fmt.Sprintf("QALL_DAEMON_ADDRESS=%s", d.daemonAddr),
	)

	resp, err := d.client.ContainerCreate(ctx, client.ContainerCreateOptions{
		Name: containerName,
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
		_ = os.Remove(tokenPath)
		return "", fmt.Errorf("failed to create worker container: %w", err)
	}

	if _, err := d.client.ContainerStart(ctx, resp.ID, client.ContainerStartOptions{}); err != nil {
		_ = os.Remove(tokenPath)
		d.removeContainerBestEffort(ctx, resp.ID)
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

func (r *DockerRuntime) Stop(
	ctx context.Context,
	containerID string,
) error {
	timeout := 10

	if _, err := r.client.ContainerStop(
		ctx,
		containerID,
		client.ContainerStopOptions{
			Timeout: &timeout,
		},
	); err != nil {
		if errdefs.IsNotFound(err) {
			return nil
		}

		return err
	}

	return nil
}

// StopAll gracefully stops every running task/worker container spawned by this
// daemon. It is meant to be called during daemon shutdown so that task
// containers are not left running as orphans when the daemon dies.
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
	return d.client.Close()
}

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
	}
}

// removeDataloaderVolumesBestEffort removes the volumes a task created when the
// container fails to be created or started. Failures are only logged: the run's
// reaper sweeps leftovers anyway.
func (d *DockerRuntime) removeDataloaderVolumesBestEffort(ctx context.Context, volumeNames []string) {
	for _, volName := range volumeNames {
		if err := d.removeDataloaderVolume(ctx, volName); err != nil {
			log.Printf("[Dataloader] Failed to roll back volume %s: %v", volName, err)
		}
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
