package runtime

import (
	"context"
	"errors"
	"reflect"
	"regexp"
	"strings"
	"testing"

	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/api/types/plugin"

	"github.com/qall-project/qall-daemon/server/internal/object"
)

func TestNormalizeDst(t *testing.T) {
	tests := []struct {
		name    string
		dst     string
		want    string
		wantErr bool
	}{
		{name: "empty is rejected", dst: "", wantErr: true},
		{name: "blank is rejected", dst: "  ", wantErr: true},
		{name: "root is rejected", dst: "/", wantErr: true},
		{name: "traversal is rejected", dst: "..", wantErr: true},
		{name: "inner traversal is rejected", dst: "a/../b", wantErr: true},
		{name: "leading ./ and trailing / are stripped", dst: "./my_data/", want: "my_data"},
		{name: "plain relative path is kept", dst: "my_data", want: "my_data"},
		{name: "absolute path is made relative", dst: "/my_data/", want: "my_data"},
		{name: "backslashes become separators", dst: `a\b`, want: "a/b"},
		{name: "nested path is kept", dst: "data/mnist", want: "data/mnist"},
		{name: "nested absolute path is kept", dst: "/data/mnist/", want: "data/mnist"},
		{name: "surrounding whitespace is trimmed", dst: "  my_bucket  ", want: "my_bucket"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := normalizeDst(tt.dst)

			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected an error for dst %q, got %q", tt.dst, got)
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if got != tt.want {
				t.Fatalf("normalizeDst(%q) = %q, want %q", tt.dst, got, tt.want)
			}
		})
	}
}

func TestDataloaderMountTarget(t *testing.T) {
	tests := []struct {
		name    string
		dst     string
		want    string
		wantErr bool
	}{
		{name: "plain name", dst: "my_bucket", want: "/my_bucket"},
		{name: "absolute name", dst: "/my_bucket/", want: "/my_bucket"},
		{name: "nested name", dst: "data/mnist", want: "/data/mnist"},
		{name: "root is rejected", dst: "/", wantErr: true},
		{name: "traversal is rejected", dst: "..", wantErr: true},
		{name: "task sandbox is reserved", dst: "workdir", wantErr: true},
		{name: "block registry is reserved", dst: "/registry/", wantErr: true},
		{name: "secrets are reserved", dst: "run/secrets", wantErr: true},
		{name: "kernel paths are reserved", dst: "proc", wantErr: true},
		{name: "nested path outside reserved roots is allowed", dst: "data/workdir", want: "/data/workdir"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := dataloaderMountTarget(tt.dst)

			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected an error for dst %q, got %q", tt.dst, got)
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if got != tt.want {
				t.Fatalf("dataloaderMountTarget(%q) = %q, want %q", tt.dst, got, tt.want)
			}
		})
	}
}

func TestDataloaderVolumeName(t *testing.T) {
	pattern := regexp.MustCompile(`^qall-dl-[0-9a-f]{16}$`)

	first := dataloaderVolumeName("run-1", "mnist")

	if !pattern.MatchString(first) {
		t.Fatalf("volume name %q does not match %q", first, pattern)
	}

	if len(first) > 63 {
		t.Fatalf("volume name %q is longer than the Docker limit (63)", first)
	}

	if second := dataloaderVolumeName("run-1", "mnist"); second != first {
		t.Fatalf("volume name is not deterministic: %q != %q", second, first)
	}

	if other := dataloaderVolumeName("run-2", "mnist"); other == first {
		t.Fatalf("different workflow runs must yield different volume names (%q)", other)
	}

	if other := dataloaderVolumeName("run-1", "coco"); other == first {
		t.Fatalf("different dataloaders must yield different volume names (%q)", other)
	}
}

func TestIsRemoteDataloaderSrc(t *testing.T) {
	tests := []struct {
		src  string
		want bool
	}{
		{src: "s3://bucket/path", want: true},
		{src: "s3a://bucket/path", want: true},
		{src: "gs://bucket/path", want: true},
		{src: "gcs://bucket/path", want: true},
		{src: "az://container/path", want: true},
		{src: "azureblob://container/path", want: true},
		{src: "file:///home/me/data", want: false},
		{src: "/home/me/data", want: false},
		{src: "relative/path", want: false},
		{src: "", want: false},
	}

	for _, tt := range tests {
		t.Run(tt.src, func(t *testing.T) {
			if got := isRemoteDataloaderSrc(tt.src); got != tt.want {
				t.Fatalf("isRemoteDataloaderSrc(%q) = %v, want %v", tt.src, got, tt.want)
			}
		})
	}
}

func TestRcloneDriverOptsS3(t *testing.T) {
	spec := object.DataloaderSpec{
		Name: "mnist",
		Src:  "s3://bucket/prefix",
		Dst:  "mnist",
		Credentials: map[string]string{
			"key":          "AKIAEXAMPLEKEY",
			"secret":       "supersecretvalue",
			"endpoint_url": "http://minio:9000",
			"region":       "fr-par",
			"token":        "sessiontokenvalue",
		},
	}

	opts, err := rcloneDriverOpts(spec)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	want := map[string]string{
		// Backend selection and remote path: the split form, no "remote"
		// named-section lookup and no config file.
		"type": "s3",
		"path": "bucket/prefix",
		// Flat backend parameters, s3-prefixed.
		"s3-access-key-id":     "AKIAEXAMPLEKEY",
		"s3-secret-access-key": "supersecretvalue",
		"s3-session-token":     "sessiontokenvalue",
		"s3-region":            "fr-par",
		"s3-endpoint":          "http://minio:9000",
		"s3-provider":          "Other",
		"s3-force-path-style":  "true",
		// VFS/mount options.
		"vfs-cache-mode":     "writes",
		"vfs-cache-max-size": "10G",
		"dir-cache-time":     "1m",
		"poll-interval":      "15s",
		"read-only":          "false",
		"allow-other":        "true",
	}

	for key, value := range want {
		if got := opts[key]; got != value {
			t.Fatalf("opts[%q] = %q, want %q", key, got, value)
		}
	}

	// The plugin has no "remote"/"config"/"cache-dir"/"umask" contract: a
	// "remote" value would be resolved as a section of the plugin's own
	// (empty) rclone.conf, and the others are not plugin options at all.
	for _, banned := range []string{"remote", "config", "cache-dir", "umask"} {
		if _, ok := opts[banned]; ok {
			t.Fatalf("opts must not contain %q: %+v", banned, opts)
		}
	}

	if len(opts) != len(want) {
		t.Fatalf("unexpected extra options: %+v", opts)
	}
}

func TestRcloneDriverOptsS3WithoutEndpoint(t *testing.T) {
	spec := object.DataloaderSpec{
		Name:        "aws",
		Src:         "s3://bucket",
		Credentials: map[string]string{"access_key_id": "AKIAEXAMPLEKEY", "secret_access_key": "supersecretvalue"},
	}

	opts, err := rcloneDriverOpts(spec)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if opts["type"] != "s3" || opts["path"] != "bucket" {
		t.Fatalf("unexpected type/path: %+v", opts)
	}
	if opts["s3-access-key-id"] != "AKIAEXAMPLEKEY" || opts["s3-secret-access-key"] != "supersecretvalue" {
		t.Fatalf("unexpected credentials: %+v", opts)
	}

	for _, key := range []string{"s3-provider", "s3-force-path-style", "s3-endpoint"} {
		if _, ok := opts[key]; ok {
			t.Fatalf("%q must only be set when an endpoint is configured: %+v", key, opts)
		}
	}
}

func TestRcloneDriverOptsGS(t *testing.T) {
	spec := object.DataloaderSpec{
		Name: "gcs-data",
		Src:  "gs://bucket/prefix",
		Credentials: map[string]string{
			"token":         "oauthaccesstokenvalue",
			"project":       "my-project",
			"client_id":     "my-client-id",
			"client_secret": "supersecretclientsecret",
		},
	}

	opts, err := rcloneDriverOpts(spec)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	for key, value := range map[string]string{
		"type":             "gs",
		"path":             "bucket/prefix",
		"gs-token":         "oauthaccesstokenvalue",
		"gs-project-id":    "my-project",
		"gs-client-id":     "my-client-id",
		"gs-client-secret": "supersecretclientsecret",
		"allow-other":      "true",
	} {
		if got := opts[key]; got != value {
			t.Fatalf("opts[%q] = %q, want %q", key, got, value)
		}
	}

	for _, banned := range []string{"remote", "config", "cache-dir", "umask"} {
		if _, ok := opts[banned]; ok {
			t.Fatalf("opts must not contain %q: %+v", banned, opts)
		}
	}
}

func TestRcloneDriverOptsAzure(t *testing.T) {
	spec := object.DataloaderSpec{
		Name: "blobs",
		Src:  "az://container/data",
		Credentials: map[string]string{
			"account_name": "myaccount",
			"account_key":  "supersecretaccountkey",
		},
	}

	opts, err := rcloneDriverOpts(spec)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	for key, value := range map[string]string{
		"type":              "azureblob",
		"path":              "container/data",
		"azureblob-account": "myaccount",
		"azureblob-key":     "supersecretaccountkey",
		"allow-other":       "true",
	} {
		if got := opts[key]; got != value {
			t.Fatalf("opts[%q] = %q, want %q", key, got, value)
		}
	}
}

func TestRcloneDriverOptsUnsupportedScheme(t *testing.T) {
	spec := object.DataloaderSpec{
		Name:        "ftp",
		Src:         "ftp://bucket/prefix",
		Credentials: map[string]string{"secret": "supersecretvalue"},
	}

	_, err := rcloneDriverOpts(spec)
	if err == nil {
		t.Fatal("expected an error for an unsupported scheme")
	}

	if !strings.Contains(err.Error(), "unsupported dataloader backend") {
		t.Fatalf("unexpected error message: %v", err)
	}

	if strings.Contains(err.Error(), "supersecretvalue") {
		t.Fatalf("error message leaks credentials: %v", err)
	}
}

func TestRedactErrorValues(t *testing.T) {
	original := errors.New("docker said: supersecretvalue is wrong")
	redacted := redactErrorValues(original, "supersecretvalue")

	if strings.Contains(redacted.Error(), "supersecretvalue") {
		t.Fatalf("secret was not redacted: %v", redacted)
	}

	if !errors.Is(redacted, original) {
		t.Fatal("redaction broke the error chain")
	}
}

func TestDataloaderMountErrorTyping(t *testing.T) {
	// A plugin-missing Docker error must classify as a missing dependency.
	cause := errors.New("Error response from daemon: plugin \"rclone\" not found")
	err := newDataloaderMountError("*", "preflight", cause, dataloaderPluginHint("amd64"))

	if !errors.Is(err, ErrDataloaderDependencyMissing) {
		t.Fatalf("expected ErrDataloaderDependencyMissing, got %v", err)
	}

	var mountErr *DataloaderMountError
	if !errors.As(err, &mountErr) {
		t.Fatalf("expected a *DataloaderMountError, got %T", err)
	}

	message := err.Error()
	for _, want := range []string{"*", "preflight", "hint", "docker plugin install rclone/docker-volume-rclone:amd64"} {
		if !strings.Contains(message, want) {
			t.Fatalf("error message %q does not contain %q", message, want)
		}
	}

	// Timeouts must be both a dataloader timeout and a context deadline, so
	// callers can branch on either.
	timeoutErr := newDataloaderMountError("mnist", "volume-create", context.DeadlineExceeded, "retry later")
	if !errors.Is(timeoutErr, ErrDataloaderTimeout) {
		t.Fatalf("expected ErrDataloaderTimeout, got %v", timeoutErr)
	}
	if !errors.Is(timeoutErr, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded in the chain, got %v", timeoutErr)
	}

	// Generic failures must map to ErrDataloaderMountFailed.
	genericErr := newDataloaderMountError("mnist", "volume-create", errors.New("boom"), "check the daemon logs")
	if !errors.Is(genericErr, ErrDataloaderMountFailed) {
		t.Fatalf("expected ErrDataloaderMountFailed, got %v", genericErr)
	}
}

func TestNormalisePluginArch(t *testing.T) {
	tests := map[string]string{
		"x86_64":  "amd64",
		"amd64":   "amd64",
		"aarch64": "arm64",
		"arm64":   "arm64",
		"armv7l":  "arm",
	}

	for arch, want := range tests {
		if got := normalisePluginArch(arch); got != want {
			t.Fatalf("normalisePluginArch(%q) = %q, want %q", arch, got, want)
		}
	}
}

func TestIsRclonePlugin(t *testing.T) {
	tests := []struct {
		name   string
		plugin plugin.Plugin
		want   bool
	}{
		{name: "install alias", plugin: plugin.Plugin{Name: "rclone"}, want: true},
		{name: "aliased name with tag", plugin: plugin.Plugin{Name: "rclone:latest"}, want: true},
		{name: "remote reference", plugin: plugin.Plugin{Name: "rclone/docker-volume-rclone:amd64"}, want: true},
		{name: "remote reference only", plugin: plugin.Plugin{Name: "some-alias", PluginReference: "rclone/docker-volume-rclone:amd64"}, want: true},
		{name: "unrelated plugin", plugin: plugin.Plugin{Name: "local-persist"}, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isRclonePlugin(tt.plugin); got != tt.want {
				t.Fatalf("isRclonePlugin(%+v) = %v, want %v", tt.plugin, got, tt.want)
			}
		})
	}
}

func TestDataloaderMountsLocalOnly(t *testing.T) {
	daemonRuntime := &DockerRuntime{}

	mounts, err := daemonRuntime.dataloaderMounts(context.Background(), "run-1", "task-1", []object.DataloaderSpec{
		{Name: "local", Src: "file:///tmp/qall-test-data", Dst: "data"},
		{Name: "local-bis", Src: "/tmp/qall-test-data", Dst: "data-bis"},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(mounts) != 2 {
		t.Fatalf("expected one read-only bind mount per destination, got %+v", mounts)
	}

	// The same host directory bound at two destinations is legitimate and must
	// expose each one at "/"+dst, exactly like a remote dataloader.
	want := []mount.Mount{
		{Type: mount.TypeBind, Source: "/tmp/qall-test-data", Target: "/data", ReadOnly: true},
		{Type: mount.TypeBind, Source: "/tmp/qall-test-data", Target: "/data-bis", ReadOnly: true},
	}
	if !reflect.DeepEqual(mounts, want) {
		t.Fatalf("local mounts = %+v, want %+v", mounts, want)
	}
}

func TestDataloaderMountsValidatesLocalTargetBeforeRemotePreflight(t *testing.T) {
	daemonRuntime := &DockerRuntime{}

	// No Docker client: a valid remote spec would fail the plugin preflight, but
	// the invalid local dst must be reported first (before any volume is
	// provisioned).
	_, err := daemonRuntime.dataloaderMounts(context.Background(), "run-1", "task-1", []object.DataloaderSpec{
		{Name: "local", Src: "/tmp/qall-test-data", Dst: ".."},
		{Name: "mnist", Src: "s3://bucket/prefix", Dst: "mnist"},
	})

	var mountErr *DataloaderMountError
	if !errors.As(err, &mountErr) || mountErr.Stage != "mount-target" {
		t.Fatalf("expected a mount-target DataloaderMountError, got %v", err)
	}
}

func TestDataloaderMountsRemoteWithoutPluginClient(t *testing.T) {
	daemonRuntime := &DockerRuntime{}

	_, err := daemonRuntime.dataloaderMounts(context.Background(), "run-1", "task-1", []object.DataloaderSpec{
		{Name: "mnist", Src: "s3://bucket/prefix", Dst: "mnist"},
	})
	if err == nil {
		t.Fatal("expected an error without a Docker client")
	}

	if !errors.Is(err, ErrDataloaderDependencyMissing) {
		t.Fatalf("expected ErrDataloaderDependencyMissing, got %v", err)
	}
}

func TestVolumeMountSources(t *testing.T) {
	mounts := []mount.Mount{
		{Type: mount.TypeBind, Source: "/tmp/data"},
		{Type: mount.TypeVolume, Source: "qall-dl-1"},
		{Type: mount.TypeVolume, Source: "qall-dl-2"},
	}

	got := volumeMountSources(mounts)

	if len(got) != 2 || got[0] != "qall-dl-1" || got[1] != "qall-dl-2" {
		t.Fatalf("volumeMountSources = %v", got)
	}
}

func TestUnsupportedOptionHint(t *testing.T) {
	drift := errors.New(`create qall-dl-1: VolumeDriver.Create: unsupported backend option "s3-not-an-option"`)
	hint := unsupportedOptionHint(drift)
	if hint == "" {
		t.Fatal("expected a targeted hint for an unsupported-option error")
	}
	if !strings.Contains(hint, `"s3-not-an-option"`) || !strings.Contains(hint, "upgrade the plugin") {
		t.Fatalf("unexpected hint: %q", hint)
	}

	other := errors.New("Error response from daemon: VolumeDriver.Create: didn't find section in config file")
	if got := unsupportedOptionHint(other); got != "" {
		t.Fatalf("expected no hint for a non-option error, got %q", got)
	}

	if got := unsupportedOptionHint(nil); got != "" {
		t.Fatalf("expected no hint for nil, got %q", got)
	}
}
