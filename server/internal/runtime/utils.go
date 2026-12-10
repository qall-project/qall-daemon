package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"

	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
	"github.com/qall-project/qall-daemon/server/internal/object"
)

const HostSandboxDir = "/tmp/qall/unifs"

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

func MarshalDataloadersSecrets(specs []object.DataloaderSpec) ([]byte, error) {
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

func DataloaderFileSources(specs []object.DataloaderSpec) []string {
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

func MappingSandboxDir(workflowRunID string) (string, error) {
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

func bridgeGatewayIP(netw *network.Inspect) (string, error) {
	for _, ipam := range netw.IPAM.Config {
		if ipam.Gateway.IsValid() {
			return ipam.Gateway.String(), nil
		}
	}
	return "", fmt.Errorf("no gateway configured")
}
