package tests

import (
	"encoding/json"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/qall-project/qall-daemon/server/internal/object"
	"github.com/qall-project/qall-daemon/server/internal/runtime"
)

func TestMappingSandboxDir_PathTraversalProtection(t *testing.T) {
	valid, err := runtime.MappingSandboxDir("run-123e4567")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if want := filepath.Join(runtime.HostSandboxDir, "run-123e4567"); valid != want {
		t.Fatalf("got %q, want %q", valid, want)
	}

	for _, unsafe := range []string{"", ".", "..", "../escape", "a/b", `a\b`, "a\x00b"} {
		if _, err := runtime.MappingSandboxDir(unsafe); err == nil {
			t.Errorf("expected error for unsafe workflow_run_id %q", unsafe)
		}
	}
}

func TestMarshalDataloadersSecrets_AndFileSources(t *testing.T) {
	specs := []object.DataloaderSpec{
		{
			Name:        "s3-data",
			Src:         "s3://bucket/train",
			Dst:         "/data/train",
			Credentials: map[string]string{"key": "val"},
		},
		{
			Name:        "local-data",
			Src:         "file:///var/data/eval/",
			Dst:         "/data/eval",
			Credentials: nil,
		},
	}

	raw, err := runtime.MarshalDataloadersSecrets(specs)
	if err != nil {
		t.Fatalf("MarshalDataloadersSecrets failed: %v", err)
	}

	var decoded map[string]map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	if creds, ok := decoded["local-data"]["creds"].(map[string]any); !ok || len(creds) != 0 {
		t.Fatalf("expected empty creds map for nil credentials, got %+v", decoded["local-data"]["creds"])
	}

	sources := runtime.DataloaderFileSources(specs)
	want := []string{"/var/data/eval"}
	if !reflect.DeepEqual(sources, want) {
		t.Fatalf("DataloaderFileSources got %v, want %v", sources, want)
	}
}
