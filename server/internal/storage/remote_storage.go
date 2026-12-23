package storage

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/qall-project/qall-daemon/server/internal/datastore"
	registryclient "github.com/qall-project/qall-registry/client/go/pkg/client"
	bs "github.com/qall-project/qall-registry/server/pkg/blockstores"
	runnerbs "github.com/qall-project/qall-runner/pkg/blockstore"
)

func newRemoteStorage(blockRegistryDir, artifactRegistryDir string, o options) (*StorageCollection, error) {
	log.Printf("[REMOTE MODE] Local cache (RW): %s | Remote: %s | Artifacts & DB (RW): %s",
		blockRegistryDir, o.remoteRegistryAddr, artifactRegistryDir)

	if o.remoteRegistryAddr == "" {
		return nil, fmt.Errorf("remote registry address is required in remote mode")
	}

	for _, dir := range []string{blockRegistryDir, artifactRegistryDir} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("failed to create storage directory %q: %w", dir, err)
		}
	}

	metaStore, err := datastore.NewSQLiteStore(artifactRegistryDir)
	if err != nil {
		return nil, fmt.Errorf("sqlite metadata store error: %w", err)
	}

	artifactBlockStore, err := bs.NewLocalBlockStore(artifactRegistryDir)
	if err != nil {
		metaStore.Close()
		return nil, fmt.Errorf("artifact block store error: %w", err)
	}

	remoteClient, err := registryclient.NewGrpcRegistryClient(registryclient.Config{
		URL:      o.remoteRegistryAddr,
		Insecure: o.remoteInsecure,
		Timeout:  30 * time.Second,
	})
	if err != nil {
		metaStore.Close()
		return nil, fmt.Errorf("init remote registry client: %w", err)
	}

	pingCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := remoteClient.Ping(pingCtx); err != nil {
		_ = remoteClient.Close()
		metaStore.Close()
		return nil, fmt.Errorf("ping remote registry %s: %w", o.remoteRegistryAddr, err)
	}

	workspace, err := runnerbs.NewWorkspace(runnerbs.Config{
		LocalDir: blockRegistryDir,
		Remote:   remoteClient,
		ReadOnly: false,
	})
	if err != nil {
		_ = remoteClient.Close()
		metaStore.Close()
		return nil, fmt.Errorf("block workspace error: %w", err)
	}

	cleanup := func() {
		log.Println("[Shutdown] Closing remote registry client and local databases...")
		_ = remoteClient.Close()
		metaStore.Close()
	}

	return &StorageCollection{
		RegistryProvider:   workspace,
		MetaStore:          metaStore,
		ArtifactBlockStore: artifactBlockStore,
		Close:              cleanup,
	}, nil
}
