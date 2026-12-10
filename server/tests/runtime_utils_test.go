package tests

import (
	"encoding/json"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/qall-project/qall-daemon/server/internal/object"
	"github.com/qall-project/qall-daemon/server/internal/runtime"
)

func TestMappingSandboxDir_SecurityValidation(t *testing.T) {
	valid, err := runtime.MappingSandboxDir("run-123e4567")
	if err != nil {
		t.Fatalf("unexpected error for valid run id: %v", err)
	}
	expected := filepath.Join(runtime.HostSandboxDir, "run-123e4567")
	if valid != expected {
		t.Fatalf("got %q, want %q", valid, expected)
	}

	invalidIDs := []string{
		"",
		".",
		"..",
		"../escape",
		"run/sub",
		`run\sub`,
		"run\x00id",
		"run\nid",
	}
	for _, id := range invalidIDs {
		if _, err := runtime.MappingSandboxDir(id); err == nil {
			t.Errorf("expected error for unsafe workflow_run_id %q, got nil", id)
		}
	}
}

func TestMarshalDataloadersSecrets(t *testing.T) {
	specs := []object.DataloaderSpec{
		{
			Name:        "s3-dataset",
			Src:         "s3://my-bucket/train",
			Dst:         "/data/train",
			Credentials: map[string]string{"access_key": "AKIA...", "secret_key": "SECRET"},
		},
		{
			Name:        "local-dataset",
			Src:         "file:///var/data/eval",
			Dst:         "/data/eval",
			Credentials: nil,
		},
	}

	raw, err := runtime.MarshalDataloadersSecrets(specs)
	if err != nil {
		t.Fatalf("MarshalDataloadersSecrets failed: %v", err)
	}

	var parsed map[string]map[string]any
	if err := json.Unmarshal(raw, &parsed); err != nil {
		t.Fatalf("invalid JSON output: %v", err)
	}

	if parsed["s3-dataset"]["src"] != "s3://my-bucket/train" || parsed["s3-dataset"]["dst"] != "/data/train" {
		t.Fatalf("unexpected s3-dataset entry: %+v", parsed["s3-dataset"])
	}
	creds, ok := parsed["local-dataset"]["creds"].(map[string]any)
	if !ok || len(creds) != 0 {
		t.Fatalf("expected empty map for nil credentials, got %+v", parsed["local-dataset"]["creds"])
	}
}

func TestDataloaderFileSources(t *testing.T) {
	specs := []object.DataloaderSpec{
		{Name: "a", Src: "file:///home/user/data1"},
		{Name: "b", Src: "file:///home/user/data1/"}, // duplicate after Clean
		{Name: "c", Src: "/opt/datasets/raw"},
		{Name: "d", Src: "s3://remote-bucket/data"}, // remote -> ignored
		{Name: "e", Src: "gs://gcs-bucket/data"},    // remote -> ignored
		{Name: "f", Src: "relative/path/ignored"},   // non-absolute -> ignored
		{Name: "g", Src: ""},
	}

	got := runtime.DataloaderFileSources(specs)
	want := []string{"/home/user/data1", "/opt/datasets/raw"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("DataloaderFileSources got %v, want %v", got, want)
	}
}
