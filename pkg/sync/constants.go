package sync

import (
	"go.podman.io/image/v5/pkg/blobinfocache/memory"
	"go.podman.io/image/v5/pkg/blobinfocache/none"
	"go.podman.io/image/v5/types"
)

var (
	// NoCache used to disable a blobinfocache
	NoCache = none.NoCache
)

// NewBlobInfoCache creates an in-memory BlobInfoCache to enable cross-repository blob mounting.
func NewBlobInfoCache() types.BlobInfoCache {
	return memory.New()
}
