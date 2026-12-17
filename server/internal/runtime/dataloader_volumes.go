package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"net/url"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"time"

	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/api/types/plugin"
	"github.com/moby/moby/client"

	"github.com/qall-project/qall-daemon/server/internal/object"
)

// DataloaderPluginDriver is the Docker volume driver used for remote
// dataloaders. It is also the plugin alias the SDK installs
// (rclone/docker-volume-rclone --alias rclone), so the driver name and the
// plugin name resolved by preflight are the same string.
const DataloaderPluginDriver = "rclone"

// Docker label keys stamped on every daemon-managed dataloader volume so the
// daemon can find them again (task/run completion, shutdown reaping) without
// any in-memory state.
const (
	// DataloaderLabelDataloader holds the dataloader name.
	DataloaderLabelDataloader = "qall.dataloader"
	// DataloaderLabelWorkflowRunID holds the workflow run the volume belongs to.
	DataloaderLabelWorkflowRunID = "qall.workflow_run_id"
	// DataloaderLabelTaskRunID holds the specific task run container the volume
	// belongs to.
	DataloaderLabelTaskRunID = "qall.task_run_id"
	// DataloaderLabelSrcHash holds a short, credential-free digest of the
	// dataloader source, so a volume created for a different source can be
	// detected without ever storing the source (which may embed credentials).
	DataloaderLabelSrcHash = "qall.dataloader_src_hash"
)

// Sentinel errors returned (wrapped in a *DataloaderMountError) by the
// dataloader volume machinery. The gRPC layer maps them to status codes, so
// they must stay stable and errors.Is-comparable.
var (
	// ErrDataloaderDependencyMissing reports that a host prerequisite (the
	// rclone Docker volume plugin, FUSE, or an architecture-compatible plugin
	// build) is missing.
	ErrDataloaderDependencyMissing = errors.New("dataloader host dependency missing")
	// ErrDataloaderMountFailed reports that the volume itself could not be
	// created, mounted, or removed.
	ErrDataloaderMountFailed = errors.New("dataloader volume mount failed")
	// ErrDataloaderTimeout reports that a Docker volume operation exceeded
	// dataloaderOpTimeout, which usually means a wedged plugin or FUSE mount.
	ErrDataloaderTimeout = errors.New("dataloader volume operation timed out")
)

// dataloaderOpTimeout bounds every Docker volume operation so a wedged plugin
// cannot hang CreateTaskRun (and therefore the whole workflow) forever.
const dataloaderOpTimeout = 30 * time.Second

// DataloaderMountError is the structured error returned for any dataloader
// volume failure. Its message carries the dataloader name, the stage that
// failed and an actionable hint — never credentials.
type DataloaderMountError struct {
	// Dataloader is the dataloader name, or "*" when the failure is not
	// specific to one dataloader (e.g. the plugin preflight).
	Dataloader string
	// Stage is the operation that failed ("preflight", "volume-create",
	// "volume-remove", "mount-target", ...).
	Stage string
	// Err is the underlying error, joined with one of the sentinel errors so
	// errors.Is keeps working for both.
	Err error
	// Hint is the human-actionable remediation (commands, host packages).
	Hint string
}

// Error implements the error interface. It never includes dataloader
// credentials: only the name, the stage, the (already sanitized) underlying
// error and the hint.
func (e *DataloaderMountError) Error() string {
	if e == nil {
		return "<nil>"
	}

	var b strings.Builder
	fmt.Fprintf(&b, "dataloader %q: %s failed", e.Dataloader, e.Stage)
	if e.Err != nil {
		fmt.Fprintf(&b, ": %v", e.Err)
	}
	if e.Hint != "" {
		fmt.Fprintf(&b, " (hint: %s)", e.Hint)
	}

	return b.String()
}

// Unwrap exposes the underlying error so errors.Is/errors.As can traverse it.
func (e *DataloaderMountError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// redactedError keeps the original error chain (Unwrap) while replacing the
// message with a version where secrets have been stripped.
type redactedError struct {
	msg string
	err error
}

func (e *redactedError) Error() string { return e.msg }
func (e *redactedError) Unwrap() error { return e.err }

// redactErrorValues returns err with every occurrence of the given secret
// values replaced by "[redacted]" in its message. The error chain is preserved
// so errors.Is/errors.As keep working. Docker error messages are opaque enough
// that a driver option could theoretically be echoed back; credentials must
// never leave the daemon.
func redactErrorValues(err error, secrets ...string) error {
	if err == nil {
		return nil
	}

	msg := err.Error()
	redacted := false

	for _, secret := range secrets {
		// Short values (e.g. a region or a boolean) are not secrets and
		// replacing them would mangle the message.
		if len(secret) < 8 || !strings.Contains(msg, secret) {
			continue
		}
		msg = strings.ReplaceAll(msg, secret, "[redacted]")
		redacted = true
	}

	if !redacted {
		return err
	}

	return &redactedError{msg: msg, err: err}
}

// normalizeDst mirrors the SDK's normalize_dst (qall/object/dataloader.py): it
// turns a dataloader mount point into a safe *relative* path. "./my_data/",
// "my_data" and "/my_data/" are equivalent and mount at "/my_data" inside the
// task container. Empty targets, the root ("/") and ".." traversal are
// rejected.
func normalizeDst(dst string) (string, error) {
	if strings.TrimSpace(dst) == "" {
		return "", fmt.Errorf("dataloader dst must not be empty")
	}

	norm := strings.ReplaceAll(strings.TrimSpace(dst), `\`, "/")

	for strings.HasPrefix(norm, "./") {
		norm = norm[2:]
	}

	norm = strings.Trim(norm, "/")
	if norm == "" {
		return "", fmt.Errorf("dataloader dst %q must point to a sub-directory, not the root", dst)
	}

	parts := strings.Split(norm, "/")
	for _, part := range parts {
		if part == ".." {
			return "", fmt.Errorf("dataloader dst %q must not contain '..' path traversal", dst)
		}
	}

	kept := make([]string, 0, len(parts))
	for _, part := range parts {
		if part == "" || part == "." {
			continue
		}
		kept = append(kept, part)
	}

	norm = strings.Join(kept, "/")
	if norm == "" {
		return "", fmt.Errorf("dataloader dst %q normalized to an empty mount point", dst)
	}

	return norm, nil
}

// reservedDataloaderTargets are container paths owned by the daemon or by the
// kernel. A dataloader mounted there would shadow the task sandbox, the block
// registry or the secrets file, so they are refused as mount targets.
var reservedDataloaderTargets = map[string]bool{
	"/workdir":     true, // per-workflow-run shared filesystem (unifs)
	"/registry":    true, // read-only block registry
	"/run":         true, // daemon secrets live under /run/secrets/...
	"/run/secrets": true,
	"/proc":        true,
	"/sys":         true,
	"/dev":         true,
}

// dataloaderMountTarget returns the absolute path a dataloader is mounted at
// inside the task container: "/" + normalizeDst(dst) ("my_bucket" ->
// "/my_bucket").
func dataloaderMountTarget(dst string) (string, error) {
	norm, err := normalizeDst(dst)
	if err != nil {
		return "", err
	}

	target := "/" + norm
	if target == "/" {
		return "", fmt.Errorf("dataloader dst %q must point to a sub-directory, not the root", dst)
	}

	if reservedDataloaderTargets[target] {
		return "", fmt.Errorf("dataloader dst %q maps to the reserved container path %q", dst, target)
	}

	return target, nil
}

// dataloaderVolumeName returns the deterministic Docker volume name for a
// (workflow_run_id, task_run_id, dataloader_name) tuple:
// "qall-dl-<sha256(workflowRunID|taskRunID|name)[:16]>".
// Scoping by taskRunID guarantees each task container owns its lifecycle
// without colliding with sibling tasks in the same workflow run.
func dataloaderVolumeName(workflowRunID, taskRunID, name string) string {
	sum := sha256.Sum256([]byte(workflowRunID + "|" + taskRunID + "|" + name))
	return "qall-dl-" + hex.EncodeToString(sum[:])[:16]
}

// dataloaderSrcHash returns a short, credential-free digest of a dataloader
// source, used as a volume label to detect volumes created for a different
// source.
func dataloaderSrcHash(src string) string {
	sum := sha256.Sum256([]byte(src))
	return hex.EncodeToString(sum[:])[:16]
}

// isRemoteDataloaderSrc reports whether src targets a remote object storage
// (s3://, gs://, az://, ...) and therefore needs a kernel mount through the
// rclone plugin. file:// and bare local paths return false: they are plain
// read-only bind mounts.
func isRemoteDataloaderSrc(src string) bool {
	parsed, err := url.Parse(strings.TrimSpace(src))
	if err != nil {
		return false
	}

	scheme := strings.ToLower(parsed.Scheme)

	return scheme != "" && scheme != "file"
}

// isForbiddenLocalSource blocks bind-mounting the root filesystem, the daemon's
// secret token directory, or the host Docker socket into a task container.
func isForbiddenLocalSource(cleanedPath string) bool {
	if cleanedPath == "/" {
		return true
	}

	secretsRoot := filepath.Clean(HostSecretsDir)
	if cleanedPath == secretsRoot || strings.HasPrefix(cleanedPath, secretsRoot+string(filepath.Separator)) {
		return true
	}

	switch cleanedPath {
	case "/var/run/docker.sock", "/run/docker.sock":
		return true
	}

	return false
}

// extractLocalHostPath turns a non-remote dataloader Src ("file:///path" or
// "/path") into a cleaned absolute host path, or returns "" if empty/relative.
func extractLocalHostPath(src string) string {
	src = strings.TrimSpace(src)
	if src == "" || isRemoteDataloaderSrc(src) {
		return ""
	}

	hostPath := src
	if strings.HasPrefix(strings.ToLower(src), "file://") {
		hostPath = src[len("file://"):]
	}

	hostPath = filepath.Clean(hostPath)
	if !filepath.IsAbs(hostPath) {
		return ""
	}

	return hostPath
}

// localDataloaderMount is one read-only bind mount backing a "file://" or bare
// absolute dataloader: the host directory to expose and the container path it
// is mounted at ("/"+dst, the same contract as remote dataloaders).
type localDataloaderMount struct {
	// Source is the cleaned absolute host directory.
	Source string
	// Target is the normalized container mount point ("/" + dst).
	Target string
}

// dataloaderLocalMounts pairs every safe local dataloader source with its
// normalized mount target, so a task reads it at "/"+dst exactly like a remote
// dataloader ("dst=local_directory" -> "/local_directory"). It only reads the
// Src and Dst fields and never touches credential content. Remote
// object-storage sources, forbidden host paths and empty/relative entries yield
// no mounts.
//
// Mounts are deduplicated on (source, target): binding the same host directory
// at two different destinations is legitimate, while repeating the exact same
// binding is not. Every mount is read-only, so a local dataloader can never
// modify (or delete) the host data it exposes; read-write local dataloaders are
// a potential follow-up once that behaviour has been tested.
func dataloaderLocalMounts(specs []object.DataloaderSpec) ([]localDataloaderMount, error) {
	var mounts []localDataloaderMount

	seen := make(map[string]bool)

	for _, spec := range specs {
		hostPath := extractLocalHostPath(spec.Src)
		if hostPath == "" || isForbiddenLocalSource(hostPath) {
			// Also rejected earlier by dataloaderMounts; never mount here.
			continue
		}

		target, err := dataloaderMountTarget(spec.Dst)
		if err != nil {
			return nil, newDataloaderMountError(
				spec.Name,
				"mount-target",
				err,
				`choose a dst that is a relative sub-directory, e.g. "local_directory"`,
			)
		}

		key := hostPath + "|" + target
		if seen[key] {
			continue
		}

		seen[key] = true
		mounts = append(mounts, localDataloaderMount{Source: hostPath, Target: target})
	}

	return mounts, nil
}

// rcloneBackendForScheme maps a dataloader URL scheme to the rclone backend
// name. Unknown schemes are rejected so a typo never results in a volume that
// silently reads the wrong remote.
func rcloneBackendForScheme(scheme string) (string, error) {
	switch strings.ToLower(scheme) {
	case "s3", "s3a", "s3n":
		return "s3", nil
	case "gs", "gcs":
		return "gs", nil
	case "az", "azureblob", "adl":
		return "azureblob", nil
	}

	return "", fmt.Errorf(
		"unsupported dataloader backend %q: supported schemes are s3:// (s3, s3a, s3n), gs:// (gs, gcs) and az:// (azureblob, adl)",
		scheme,
	)
}

// normalisedCredentials lower-cases and trims the credential keys so both the
// fsspec spellings (key, secret, endpoint_url) and the cloud-provider ones
// (access_key_id, secret_access_key, ...) resolve to the same mapping. Empty
// values are dropped.
func normalisedCredentials(creds map[string]string) map[string]string {
	out := make(map[string]string, len(creds))

	for key, value := range creds {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		out[strings.ToLower(strings.TrimSpace(key))] = value
	}

	return out
}

// lookupCredential returns the first non-empty value among the given
// (already lower-cased) credential keys.
func lookupCredential(creds map[string]string, keys ...string) string {
	for _, key := range keys {
		if value := creds[key]; value != "" {
			return value
		}
	}

	return ""
}

// sanitiseOptionValue strips CR/LF from a driver option value so a
// credential can never smuggle additional structure into an option.
func sanitiseOptionValue(value string) string {
	value = strings.ReplaceAll(value, "\r", "")
	return strings.ReplaceAll(value, "\n", "")
}

// rcloneDriverOpts returns the complete set of Docker volume driver options
// for a dataloader volume, in the rclone plugin's config-less "split form":
// "type" names the rclone backend, "path" the on-remote path, and every
// backend parameter is a flat "<backend>-<option>" entry (the contract of
// cmd/serve/docker of rclone: there is no per-volume rclone.conf section —
// a "remote" option would be looked up as a section in the plugin's own,
// empty config file, and "config"/"cache-dir"/"umask" are not plugin options
// at all).
//
// The plugin manages its own VFS cache (below
// /var/lib/docker-plugins/rclone/cache on the host); the daemon passes no
// cache directory.
//
// Credentials are only ever returned inside the options map; no error
// produced here embeds them.
func rcloneDriverOpts(spec object.DataloaderSpec) (map[string]string, error) {
	src := strings.TrimSpace(spec.Src)
	if src == "" {
		return nil, fmt.Errorf("dataloader %q has an empty source", spec.Name)
	}

	parsed, err := url.Parse(src)
	if err != nil {
		// url.Error embeds the URL, which may carry credentials: never wrap it.
		return nil, fmt.Errorf("dataloader %q has an unparseable source URL", spec.Name)
	}

	if parsed.User != nil {
		return nil, fmt.Errorf("dataloader %q must pass credentials via the credentials map, not embedded in the source URL", spec.Name)
	}

	backend, err := rcloneBackendForScheme(parsed.Scheme)
	if err != nil {
		return nil, fmt.Errorf("dataloader %q: %w", spec.Name, err)
	}

	// The plugin's "path" option is the on-remote path: the URL host
	// (bucket or container) followed by the URL path, without surrounding
	// slashes.
	objectPath := strings.Trim(parsed.Host+"/"+strings.TrimPrefix(parsed.Path, "/"), "/")
	if objectPath == "" {
		return nil, fmt.Errorf("dataloader %q source %q does not name a bucket or container", spec.Name, parsed.Scheme+"://")
	}

	opts := map[string]string{
		// Backend selection and remote path (split form).
		"type": backend,
		"path": objectPath,

		// Synchronous write-through on close() + immediate cache eviction
		// after upload so host cache state never lingers across containers.
		"vfs-cache-mode":          "writes",
		"vfs-write-back":          "0s",
		"vfs-cache-max-age":       "0s",
		"vfs-cache-poll-interval": "10s",
		"vfs-cache-max-size":      "10G",

		// Short metadata TTLs: S3/GCS/Azure do not support ChangeNotify
		// polling in rclone (poll-interval is ignored on object stores),
		// so a 1m dir-cache-time serves stale sizes/ETags for 60 seconds.
		"dir-cache-time": "5s",
		"attr-timeout":   "1s",

		"read-only":   "false",
		"allow-other": "true",
	}

	creds := normalisedCredentials(spec.Credentials)

	switch backend {
	case "s3":
		// Prevent rclone from calling HeadBucket/CreateBucket on first write,
		// which fails with AccessDenied (EIO) when task credentials only grant
		// object-level permissions (s3:GetObject / s3:PutObject / s3:ListBucket).
		opts["s3-no-check-bucket"] = "true"

		if v := lookupCredential(creds, "key", "access_key", "access_key_id", "aws_access_key_id", "access-key-id"); v != "" {
			opts["s3-access-key-id"] = sanitiseOptionValue(v)
		}
		if v := lookupCredential(creds, "secret", "secret_key", "secret_access_key", "aws_secret_access_key", "secret-access-key"); v != "" {
			opts["s3-secret-access-key"] = sanitiseOptionValue(v)
		}
		if v := lookupCredential(creds, "token", "session_token", "aws_session_token"); v != "" {
			opts["s3-session-token"] = sanitiseOptionValue(v)
		}
		if v := lookupCredential(creds, "region", "region_name"); v != "" {
			opts["s3-region"] = sanitiseOptionValue(v)
		}
		if endpoint := lookupCredential(creds, "endpoint_url", "endpoint", "client_kwargs_endpoint_url"); endpoint != "" {
			opts["s3-endpoint"] = sanitiseOptionValue(endpoint)
			// Self-hosted S3 (MinIO, Ceph, ...) is not an AWS endpoint and
			// usually needs path-style addressing.
			opts["s3-provider"] = "Other"
			opts["s3-force-path-style"] = "true"
		}
	case "gs":
		// The fsspec GCS "token" is an OAuth access token: it maps to
		// rclone's "token" option, not to service_account_file (which
		// expects a path readable from inside the plugin container).
		if v := lookupCredential(creds, "token", "access_token"); v != "" {
			opts["gs-token"] = sanitiseOptionValue(v)
		}
		if v := lookupCredential(creds, "project", "project_id"); v != "" {
			opts["gs-project-id"] = sanitiseOptionValue(v)
		}
		if v := lookupCredential(creds, "key", "client_id"); v != "" {
			opts["gs-client-id"] = sanitiseOptionValue(v)
		}
		if v := lookupCredential(creds, "secret", "client_secret"); v != "" {
			opts["gs-client-secret"] = sanitiseOptionValue(v)
		}
	case "azureblob":
		// Note: normalisedCredentials lower-cases every key before lookup.
		if v := lookupCredential(creds, "account_name", "account", "accountname", "azaccount"); v != "" {
			opts["azureblob-account"] = sanitiseOptionValue(v)
		}
		if v := lookupCredential(creds, "account_key", "accountkey", "key", "account-key"); v != "" {
			opts["azureblob-key"] = sanitiseOptionValue(v)
		}
	}

	return opts, nil
}

// validateDataloaderName ensures a dataloader name is safe to use as a
// Docker label value and volume identifier (it becomes part of the volume's
// labels and error messages).
func validateDataloaderName(name string) error {
	if name == "" {
		return fmt.Errorf("dataloader name is required")
	}
	if name == "." || name == ".." {
		return fmt.Errorf("dataloader name %q is not a valid name", name)
	}
	if strings.ContainsAny(name, `/\`) {
		return fmt.Errorf("dataloader name %q must not contain path separators", name)
	}
	for _, r := range name {
		if r < 0x20 || r == 0x7f {
			return fmt.Errorf("dataloader name %q must not contain control characters", name)
		}
	}

	return nil
}

// dataloaderPluginHint returns the actionable remediation for a missing or
// disabled rclone plugin. arch is the Docker engine architecture.
func dataloaderPluginHint(arch string) string {
	return fmt.Sprintf(
		"install the rclone Docker volume plugin on the host: docker plugin install rclone/docker-volume-rclone:%s --alias rclone --grant-all-permissions; on Linux also install fuse3 and make sure /dev/fuse is available (qall dataloader setup does this automatically)",
		normalisePluginArch(arch),
	)
}

// normalisePluginArch maps the architecture reported by `docker version` to
// the tag published for the rclone plugin image.
func normalisePluginArch(arch string) string {
	switch strings.ToLower(strings.TrimSpace(arch)) {
	case "x86_64", "x86-64", "amd64":
		return "amd64"
	case "aarch64", "arm64", "arm64v8":
		return "arm64"
	case "armv7l", "armhf", "arm":
		return "arm"
	default:
		if arch == "" {
			return goruntime.GOARCH
		}
		return strings.ToLower(strings.TrimSpace(arch))
	}
}

// isRclonePlugin reports whether the installed plugin is the rclone volume
// plugin, matched either by its install alias (--alias rclone) or by its
// remote reference (rclone/docker-volume-rclone).
func isRclonePlugin(p plugin.Plugin) bool {
	name := strings.ToLower(p.Name)
	if name == DataloaderPluginDriver ||
		strings.HasPrefix(name, DataloaderPluginDriver+":") {
		return true
	}
	if strings.HasPrefix(name, "rclone/docker-volume-rclone") {
		return true
	}
	return strings.Contains(strings.ToLower(p.PluginReference), "rclone/docker-volume-rclone")
}

// newDataloaderMountError builds the structured error for a failed stage,
// classifying the underlying error into one of the sentinel errors so the gRPC
// layer can map it to a status code.
func newDataloaderMountError(dataloader, stage string, err error, hint string) *DataloaderMountError {
	return &DataloaderMountError{
		Dataloader: dataloader,
		Stage:      stage,
		Err:        classifyDataloaderVolumeErr(err),
		Hint:       hint,
	}
}

// classifyDataloaderVolumeErr joins err with the sentinel that describes the
// failure. Joining (instead of replacing) keeps errors.Is working for both the
// sentinel and the original error — notably context.DeadlineExceeded.
func classifyDataloaderVolumeErr(err error) error {
	if err == nil {
		return nil
	}

	// Already classified: keep the error (and its message) as-is.
	if errors.Is(err, ErrDataloaderDependencyMissing) ||
		errors.Is(err, ErrDataloaderTimeout) ||
		errors.Is(err, ErrDataloaderMountFailed) {
		return err
	}

	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || errdefs.IsDeadlineExceeded(err) {
		return errors.Join(ErrDataloaderTimeout, err)
	}
	if isDataloaderDependencyError(err) {
		return errors.Join(ErrDataloaderDependencyMissing, err)
	}

	return errors.Join(ErrDataloaderMountFailed, err)
}

// isDataloaderDependencyError reports whether a Docker error indicates a
// missing host dependency (plugin absent/disabled, FUSE unavailable) rather
// than a generic volume or object-storage failure.
func isDataloaderDependencyError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrDataloaderDependencyMissing) {
		return true
	}

	msg := strings.ToLower(err.Error())
	for _, needle := range []string{
		"no such plugin",
		"plugin not found",
		"plugin \"rclone\" not found",
		"plugin rclone not found",
		"looking up volume plugin",
		"legacy plugin",
		"is disabled",
		"fuse",
	} {
		if strings.Contains(msg, needle) {
			return true
		}
	}

	return false
}

// ensureRclonePluginAvailable verifies that the rclone Docker volume plugin is
// installed and enabled before any volume is created, so a missing host
// dependency surfaces as a clean ErrDataloaderDependencyMissing instead of a
// raw Docker error (or a hang).
func (d *DockerRuntime) ensureRclonePluginAvailable(ctx context.Context) error {
	arch := goruntime.GOARCH
	hint := dataloaderPluginHint(arch)

	if d.client == nil {
		return newDataloaderMountError("*", "preflight", ErrDataloaderDependencyMissing, hint)
	}

	opCtx, cancel := context.WithTimeout(ctx, dataloaderOpTimeout)
	defer cancel()

	if version, err := d.client.ServerVersion(opCtx, client.ServerVersionOptions{}); err == nil {
		arch = version.Arch
		hint = dataloaderPluginHint(arch)
	}

	plugins, err := d.client.PluginList(opCtx, client.PluginListOptions{})
	if err != nil {
		return newDataloaderMountError(
			"*",
			"preflight",
			fmt.Errorf("failed to list Docker plugins: %w", err),
			hint,
		)
	}

	for _, p := range plugins.Items {
		if !isRclonePlugin(p) {
			continue
		}
		if !p.Enabled {
			return newDataloaderMountError(
				"*",
				"preflight",
				fmt.Errorf("rclone Docker volume plugin %q is installed but disabled: %w", p.Name, ErrDataloaderDependencyMissing),
				hint+"; enable it with: docker plugin enable "+p.Name,
			)
		}

		return nil
	}

	return newDataloaderMountError(
		"*",
		"preflight",
		fmt.Errorf("rclone Docker volume plugin (alias %q) is not installed: %w", DataloaderPluginDriver, ErrDataloaderDependencyMissing),
		hint,
	)
}

// ensureDataloaderVolume creates (or reuses) the Docker volume backing one
// dataloader of a task container. Volume creation is bounded by
// dataloaderOpTimeout. The rclone plugin owns its VFS cache itself; the daemon
// only manages the volume and its labels.
func (d *DockerRuntime) ensureDataloaderVolume(
	ctx context.Context,
	workflowRunID string,
	taskRunID string,
	spec object.DataloaderSpec,
) (string, error) {
	hint := dataloaderPluginHint(goruntime.GOARCH)
	dataloader := spec.Name

	if d.client == nil {
		return "", newDataloaderMountError(dataloader, "volume-create", ErrDataloaderDependencyMissing, hint)
	}

	if err := validateDataloaderName(spec.Name); err != nil {
		return "", newDataloaderMountError(dataloader, "volume-create", err, "dataloader names must be safe label values")
	}

	volName := dataloaderVolumeName(workflowRunID, taskRunID, spec.Name)

	opts, err := rcloneDriverOpts(spec)
	if err != nil {
		// Never leak credentials: they only ever live inside opts.
		return "", newDataloaderMountError(dataloader, "volume-create", redactErrorValues(err, credentialValues(spec)...), "check the dataloader source and credentials")
	}

	labels := map[string]string{
		DataloaderLabelDataloader:    spec.Name,
		DataloaderLabelWorkflowRunID: workflowRunID,
		DataloaderLabelSrcHash:       dataloaderSrcHash(spec.Src),
	}
	if taskRunID != "" {
		labels[DataloaderLabelTaskRunID] = taskRunID
	}

	create := func() error {
		opCtx, cancel := context.WithTimeout(ctx, dataloaderOpTimeout)
		defer cancel()

		_, err := d.client.VolumeCreate(opCtx, client.VolumeCreateOptions{
			Name:       volName,
			Driver:     DataloaderPluginDriver,
			DriverOpts: opts,
			Labels:     labels,
		})

		return err
	}

	err = create()
	if err != nil && isDataloaderVolumeConflict(err) {
		// A volume with the same name exists with different options (stale
		// credentials, changed dst, ...): remove it and retry exactly once.
		log.Printf("[Dataloader] Volume %s exists with stale options, recreating it", volName)

		if removeErr := d.removeDataloaderVolume(ctx, volName); removeErr != nil {
			return "", newDataloaderMountError(
				dataloader,
				"volume-create",
				redactErrorValues(errors.Join(err, removeErr), credentialValues(spec)...),
				hint,
			)
		}

		err = create()
	}

	if err != nil {
		// Surface option drift between the daemon and the installed plugin
		// with a targeted hint; everything else keeps the plugin hint.
		if targeted := unsupportedOptionHint(err); targeted != "" {
			hint = targeted
		}

		return "", newDataloaderMountError(
			dataloader,
			"volume-create",
			redactErrorValues(err, credentialValues(spec)...),
			hint,
		)
	}

	log.Printf(
		"[Dataloader] Volume %s ready for workflow run %s / task run %s (dataloader %s)",
		volName,
		workflowRunID,
		taskRunID,
		spec.Name,
	)

	return volName, nil
}

// isDataloaderVolumeConflict reports whether a VolumeCreate error means a
// volume with the same name already exists with different options.
func isDataloaderVolumeConflict(err error) bool {
	if err == nil {
		return false
	}
	if errdefs.IsConflict(err) || errdefs.IsAlreadyExists(err) {
		return true
	}

	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "already exists") && (strings.Contains(msg, "option") || strings.Contains(msg, "different"))
}

// unsupportedOptionHint returns a targeted hint when the plugin rejects one
// of the daemon's driver options ("unsupported backend option"), so drift
// between the daemon's option set and the installed rclone plugin stays
// diagnosable. It returns "" for every other error.
func unsupportedOptionHint(err error) string {
	if err == nil {
		return ""
	}

	msg := err.Error()
	if !strings.Contains(strings.ToLower(msg), "unsupported backend option") {
		return ""
	}

	// Quote the rejected option name when the plugin echoes it.
	option := "one of the volume options"
	if start := strings.Index(msg, `"`); start >= 0 {
		rest := msg[start+1:]
		if end := strings.Index(rest, `"`); end >= 0 {
			option = "option " + msg[start:start+1+end+1]
		}
	}

	return fmt.Sprintf(
		"the installed rclone Docker volume plugin rejected %s as unsupported; upgrade the plugin (docker plugin upgrade rclone/docker-volume-rclone --grant-all-permissions rclone/docker-volume-rclone) or report it so the daemon's volume options can be corrected",
		option,
	)
}

// credentialValues returns the credential values of a spec, for redaction.
func credentialValues(spec object.DataloaderSpec) []string {
	values := make([]string, 0, len(spec.Credentials))
	for _, value := range spec.Credentials {
		values = append(values, value)
	}

	return values
}

// removeDataloaderVolume removes a dataloader volume. A missing volume is not
// an error: removal is best-effort at the end of a run.
func (d *DockerRuntime) removeDataloaderVolume(ctx context.Context, volName string) error {
	if d.client == nil || volName == "" {
		return nil
	}

	opCtx, cancel := context.WithTimeout(ctx, dataloaderOpTimeout)
	defer cancel()

	if _, err := d.client.VolumeRemove(opCtx, volName, client.VolumeRemoveOptions{}); err != nil {
		if errdefs.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("failed to remove dataloader volume %s: %w", volName, err)
	}

	return nil
}

// ReapTaskDataloaderVolumes removes every dataloader volume belonging to a
// single task run container. Callers may invoke this right after removing an
// exited task container so volumes do not linger until the entire workflow ends.
func (d *DockerRuntime) ReapTaskDataloaderVolumes(ctx context.Context, taskRunID string) error {
	if taskRunID == "" || d.client == nil {
		return nil
	}

	var errs []error

	opCtx, cancel := context.WithTimeout(ctx, dataloaderOpTimeout)
	defer cancel()

	filters := make(client.Filters).Add("label", DataloaderLabelTaskRunID+"="+taskRunID)

	volumes, err := d.client.VolumeList(opCtx, client.VolumeListOptions{Filters: filters})
	if err != nil {
		return fmt.Errorf("failed to list dataloader volumes of task run %s: %w", taskRunID, err)
	}

	for _, volume := range volumes.Items {
		if err := d.removeDataloaderVolume(ctx, volume.Name); err != nil {
			errs = append(errs, err)
			continue
		}

		log.Printf("[Dataloader] Reaped volume %s of task run %s", volume.Name, taskRunID)
	}

	return errors.Join(errs...)
}

// ReapRunDataloaderVolumes removes every dataloader volume belonging to a
// workflow run (across all task containers in that run). It is used on run
// completion and on shutdown and is label-driven, so it also cleans up volumes
// left behind by a previous daemon process.
func (d *DockerRuntime) ReapRunDataloaderVolumes(ctx context.Context, workflowRunID string) error {
	if workflowRunID == "" || d.client == nil {
		return nil
	}

	var errs []error

	opCtx, cancel := context.WithTimeout(ctx, dataloaderOpTimeout)
	defer cancel()

	filters := make(client.Filters).Add("label", DataloaderLabelWorkflowRunID+"="+workflowRunID)

	volumes, err := d.client.VolumeList(opCtx, client.VolumeListOptions{Filters: filters})
	if err != nil {
		return fmt.Errorf("failed to list dataloader volumes of workflow run %s: %w", workflowRunID, err)
	}

	for _, volume := range volumes.Items {
		if err := d.removeDataloaderVolume(ctx, volume.Name); err != nil {
			errs = append(errs, err)
			continue
		}

		log.Printf("[Dataloader] Reaped volume %s of workflow run %s", volume.Name, workflowRunID)
	}

	return errors.Join(errs...)
}

// RemoveDataloaderVolumes removes the named dataloader volumes of a workflow
// run across any task containers that created them. Because volume names are
// scoped per task run, volumes are resolved via Docker labels. Removal is
// best-effort: errors are aggregated so one stuck volume does not keep the
// others alive.
func (d *DockerRuntime) RemoveDataloaderVolumes(ctx context.Context, workflowRunID string, names []string) error {
	if len(names) == 0 || workflowRunID == "" || d.client == nil {
		return nil
	}

	wanted := make(map[string]bool, len(names))
	for _, name := range names {
		if name != "" {
			wanted[name] = true
		}
	}
	if len(wanted) == 0 {
		return nil
	}

	opCtx, cancel := context.WithTimeout(ctx, dataloaderOpTimeout)
	defer cancel()

	filters := make(client.Filters).Add("label", DataloaderLabelWorkflowRunID+"="+workflowRunID)

	volumes, err := d.client.VolumeList(opCtx, client.VolumeListOptions{Filters: filters})
	if err != nil {
		return fmt.Errorf("failed to list dataloader volumes of workflow run %s: %w", workflowRunID, err)
	}

	var errs []error

	for _, volume := range volumes.Items {
		dlName := volume.Labels[DataloaderLabelDataloader]
		if !wanted[dlName] {
			continue
		}

		if err := d.removeDataloaderVolume(ctx, volume.Name); err != nil {
			errs = append(errs, err)
			continue
		}

		log.Printf(
			"[Dataloader] Removed volume %s of workflow run %s (dataloader %s)",
			volume.Name,
			workflowRunID,
			dlName,
		)
	}

	return errors.Join(errs...)
}

// dataloaderMounts turns the dataloader specs of a task into container mounts:
// one rclone-backed Docker volume per remote dataloader (scoped to this task
// container), mounted read-write at "/"+dst, and a read-only bind mount per
// safe file:// / bare absolute source, mounted at "/"+dst as well
// (dst="local_directory" -> "/local_directory"). Local mounts are read-only: a
// local dataloader must never be able to modify the host data it exposes.
//
// Volumes created by a failing call are removed again (reverse order) so a
// partially provisioned task never leaks a volume.
func (d *DockerRuntime) dataloaderMounts(
	ctx context.Context,
	workflowRunID string,
	taskRunID string,
	specs []object.DataloaderSpec,
) ([]mount.Mount, error) {
	if len(specs) == 0 {
		return nil, nil
	}

	hasRemote := false
	for _, spec := range specs {
		if isRemoteDataloaderSrc(spec.Src) {
			hasRemote = true
			continue
		}
		if hostPath := extractLocalHostPath(spec.Src); hostPath != "" && isForbiddenLocalSource(hostPath) {
			return nil, newDataloaderMountError(
				spec.Name,
				"mount-source",
				fmt.Errorf("local dataloader path %q is restricted by the daemon", hostPath),
				"point file:// dataloaders to a non-system data directory",
			)
		}
	}

	// Resolve local bind mounts up front: an invalid dst must fail the task
	// before any remote volume is created.
	localMounts, err := dataloaderLocalMounts(specs)
	if err != nil {
		return nil, err
	}

	// Preflight once per task: a missing plugin must surface even before the
	// first volume is created.
	if hasRemote {
		if err := d.ensureRclonePluginAvailable(ctx); err != nil {
			return nil, err
		}
	}

	var mounts []mount.Mount

	created := make([]string, 0, len(specs))
	seen := make(map[string]bool)

	cleanup := func() {
		for i := len(created) - 1; i >= 0; i-- {
			if err := d.removeDataloaderVolume(ctx, created[i]); err != nil {
				log.Printf("[Dataloader] Failed to roll back volume %s: %v", created[i], err)
			}
		}
	}

	for _, spec := range specs {
		if !isRemoteDataloaderSrc(spec.Src) {
			continue
		}

		target, err := dataloaderMountTarget(spec.Dst)
		if err != nil {
			cleanup()
			return nil, newDataloaderMountError(spec.Name, "mount-target", err, "choose a dst that is a relative sub-directory, e.g. \"my_bucket\" or \"data/mnist\"")
		}

		volName := dataloaderVolumeName(workflowRunID, taskRunID, spec.Name)
		key := volName + "|" + target
		if seen[key] {
			continue
		}
		seen[key] = true

		if _, err := d.ensureDataloaderVolume(ctx, workflowRunID, taskRunID, spec); err != nil {
			cleanup()
			return nil, err
		}

		created = append(created, volName)
		mounts = append(mounts, mount.Mount{
			Type:     mount.TypeVolume,
			Source:   volName,
			Target:   target,
			ReadOnly: false,
		})
	}

	// file:// and bare absolute sources stay plain read-only bind mounts: no
	// FUSE, no credentials and no host dependency. They are exposed at "/"+dst,
	// the same contract as remote dataloaders.
	for _, local := range localMounts {
		mounts = append(mounts, mount.Mount{
			Type:     mount.TypeBind,
			Source:   local.Source,
			Target:   local.Target,
			ReadOnly: true,
		})
	}

	return mounts, nil
}

// volumeMountSources returns the volume names referenced by the given mounts,
// so a failed container creation can roll the just-created volumes back.
func volumeMountSources(mounts []mount.Mount) []string {
	var sources []string

	for _, m := range mounts {
		if m.Type == mount.TypeVolume && m.Source != "" {
			sources = append(sources, m.Source)
		}
	}

	return sources
}

// containerDataloaderError wraps a ContainerCreate/ContainerStart error into a
// DataloaderMountError when it looks dataloader-related (plugin, FUSE, or one
// of the dataloader volumes of this task). It returns nil otherwise so the
// caller keeps its original error.
func containerDataloaderError(stage string, err error, volumeNames []string) error {
	if err == nil {
		return nil
	}

	msg := strings.ToLower(err.Error())

	related := false
	for _, needle := range []string{"plugin", "fuse", "volume"} {
		if strings.Contains(msg, needle) {
			related = true
			break
		}
	}
	if !related {
		for _, name := range volumeNames {
			if name != "" && strings.Contains(err.Error(), name) {
				related = true
				break
			}
		}
	}
	if !related {
		return nil
	}

	return newDataloaderMountError("*", stage, err, dataloaderPluginHint(goruntime.GOARCH))
}
