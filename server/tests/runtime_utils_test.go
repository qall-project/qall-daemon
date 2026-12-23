package tests

import (
	"encoding/json"
	"net/netip"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/moby/moby/api/types/network"

	"github.com/qall-project/qall-daemon/server/internal/object"
	"github.com/qall-project/qall-daemon/server/internal/runtime"
)

func TestBridgeGatewayIP(t *testing.T) {
	tests := []struct {
		name    string
		netw    *network.Inspect
		want    string
		wantErr bool
	}{
		{
			name: "bridge network with gateway",
			netw: &network.Inspect{
				Network: network.Network{
					IPAM: network.IPAM{
						Driver: "default",
						Config: []network.IPAMConfig{
							{
								Subnet:  netip.MustParsePrefix("172.18.0.0/16"),
								Gateway: netip.MustParseAddr("172.18.0.1"),
							},
						},
					},
				},
			},
			want: "172.18.0.1",
		},
		{
			name: "no gateway configured",
			netw: &network.Inspect{
				Network: network.Network{
					IPAM: network.IPAM{Config: []network.IPAMConfig{}},
				},
			},
			wantErr: true,
		},
		{
			name:    "empty ipam config",
			netw:    &network.Inspect{},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := runtime.BridgeGatewayIP(tt.netw)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected an error, got gateway %q", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tt.want {
				t.Fatalf("got gateway %q, want %q", got, tt.want)
			}
		})
	}
}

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

func TestDataloaderFileSources(t *testing.T) {
	tests := []struct {
		name  string
		specs []object.DataloaderSpec
		want  []string
	}{
		{name: "no specs", specs: nil, want: nil},
		{name: "file scheme stripped", specs: []object.DataloaderSpec{{Src: "file:///home/me/data"}}, want: []string{"/home/me/data"}},
		{name: "bare absolute kept", specs: []object.DataloaderSpec{{Src: "/home/me/data"}}, want: []string{"/home/me/data"}},
		{name: "trailing slash trimmed", specs: []object.DataloaderSpec{{Src: "file:///var/data/eval/"}}, want: []string{"/var/data/eval"}},
		{name: "object storage skipped", specs: []object.DataloaderSpec{{Src: "s3://bucket/path"}, {Src: "gs://bucket/path"}}, want: nil},
		{name: "relative and empty skipped", specs: []object.DataloaderSpec{{Src: ""}, {Src: "  "}, {Src: "relative/path"}}, want: nil},
		{name: "duplicates removed", specs: []object.DataloaderSpec{{Src: "file:///home/me/data"}, {Src: "/home/me/data"}}, want: []string{"/home/me/data"}},
		{name: "mixed sources", specs: []object.DataloaderSpec{{Src: "file:///home/me/data"}, {Src: "s3://bucket/path"}, {Src: "/opt/shared"}, {Src: ""}}, want: []string{"/home/me/data", "/opt/shared"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := runtime.DataloaderFileSources(tt.specs); !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("got %v, want %v", got, tt.want)
			}
		})
	}
}

func TestMarshalDataloadersSecrets(t *testing.T) {
	specs := []object.DataloaderSpec{
		{
			Name:        "mnist",
			Src:         "s3://bucket/mnist",
			Dst:         "/data/mnist",
			Credentials: map[string]string{"access_key": "AKIA..."},
		},
		{
			Name: "local",
			Src:  "file:///home/me/data",
			Dst:  "/data/local",
		},
	}

	data, err := runtime.MarshalDataloadersSecrets(specs)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var parsed map[string]map[string]any
	if err := json.Unmarshal(data, &parsed); err != nil {
		t.Fatalf("output is not valid JSON: %v", err)
	}

	if len(parsed) != 2 {
		t.Fatalf("expected 2 dataloaders, got %d: %s", len(parsed), data)
	}
	if mnist := parsed["mnist"]; mnist["src"] != "s3://bucket/mnist" || mnist["dst"] != "/data/mnist" {
		t.Fatalf("unexpected mnist entry: %v", mnist)
	}
	if creds, ok := parsed["mnist"]["creds"].(map[string]any); !ok || creds["access_key"] != "AKIA..." {
		t.Fatalf("unexpected mnist creds: %v", parsed["mnist"]["creds"])
	}
	if localCreds, ok := parsed["local"]["creds"].(map[string]any); !ok || len(localCreds) != 0 {
		t.Fatalf("expected nil creds to serialize as empty object, got %v", parsed["local"]["creds"])
	}
}
