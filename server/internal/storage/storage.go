package storage

import (
	"github.com/qall-project/qall-daemon/server/internal/datastore"
	"github.com/qall-project/qall-registry/server/pkg/blockstores"
	runnerbs "github.com/qall-project/qall-runner/pkg/blockstore"
)

type StorageCollection struct {
	RegistryProvider   runnerbs.BlockWorkspace
	MetaStore          datastore.MetadataStore
	ArtifactBlockStore blockstores.BlockStore
	Close              func()
}

type Option func(*options)

type options struct {
	remoteRegistryAddr string
	remoteInsecure     bool
}

func WithRemoteRegistry(addr string, insecure bool) Option {
	return func(o *options) {
		o.remoteRegistryAddr = addr
		o.remoteInsecure = insecure
	}
}

func NewStorage(isLocal bool, blockRegistryDir, artifactRegistryDir string) (*StorageCollection, error) {
	return NewStorageWithOptions(isLocal, blockRegistryDir, artifactRegistryDir)
}

func NewStorageWithOptions(isLocal bool, blockRegistryDir, artifactRegistryDir string, opts ...Option) (*StorageCollection, error) {
	var o options
	for _, opt := range opts {
		opt(&o)
	}

	if isLocal {
		return newLocalStorage(blockRegistryDir, artifactRegistryDir)
	}
	return newRemoteStorage(blockRegistryDir, artifactRegistryDir, o)
}
