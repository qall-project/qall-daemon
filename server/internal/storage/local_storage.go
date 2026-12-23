package storage

import (
	"fmt"
	"log"
	"os"

	"github.com/qall-project/qall-daemon/server/internal/datastore"
	bs "github.com/qall-project/qall-registry/server/pkg/blockstores"
	runnerbs "github.com/qall-project/qall-runner/pkg/blockstore"
)

func newLocalStorage(blockRegistryDir, artifactRegistryDir string) (*StorageCollection, error) {
	log.Printf("[LOCAL MODE] Blocks (RO): %s | Artifacts & DB (RW): %s", blockRegistryDir, artifactRegistryDir)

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

	workspace, err := runnerbs.NewWorkspace(runnerbs.Config{
		LocalDir: blockRegistryDir,
		ReadOnly: true,
	})
	if err != nil {
		metaStore.Close()
		return nil, fmt.Errorf("block workspace error: %w", err)
	}

	cleanup := func() {
		log.Println("[Shutdown] Closing local databases...")
		metaStore.Close()
	}

	return &StorageCollection{
		RegistryProvider:   workspace,
		MetaStore:          metaStore,
		ArtifactBlockStore: artifactBlockStore,
		Close:              cleanup,
	}, nil
}
