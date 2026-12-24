package task

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/AliyunContainerService/image-syncer/pkg/cache"
	"github.com/AliyunContainerService/image-syncer/pkg/concurrent"
	"github.com/AliyunContainerService/image-syncer/pkg/sync"
	"github.com/AliyunContainerService/image-syncer/pkg/utils"
	"github.com/AliyunContainerService/image-syncer/pkg/utils/types"
	"github.com/opencontainers/go-digest"
	imgtypes "go.podman.io/image/v5/types"
)

// URLOptions configures filtering, caching, and concurrency controls for a URLTask.
type URLOptions struct {
	OSFilterList    []string
	ArchFilterList  []string
	AttestationMode sync.AttestationMode
	ForceUpdate     bool
	BlobCache       imgtypes.BlobInfoCache
	BlobDedup       *sync.BlobDeduplicator
	BlobSem         chan struct{}
	Transfer        TransferOptions
	SyncCache       *cache.SyncCache
	CacheMode       cache.Mode
	CacheTTL        time.Duration
}

// URLTask converts an image RepoURL pair (specific tag or digest) to BlobTask(s) and ManifestTask(s).
type URLTask struct {
	source      *utils.RepoURL
	destination *utils.RepoURL

	sourceAuth      types.Auth
	destinationAuth types.Auth

	osFilterList, archFilterList []string
	attestationMode              sync.AttestationMode

	forceUpdate bool

	blobCache imgtypes.BlobInfoCache
	blobDedup *sync.BlobDeduplicator
	blobSem   chan struct{}
	transfer  TransferOptions

	syncCache *cache.SyncCache
	cacheMode cache.Mode
	cacheTTL  time.Duration
}

func NewURLTask(source, destination *utils.RepoURL,
	sourceAuth, destinationAuth types.Auth, opts URLOptions) Task {
	return &URLTask{
		source:          source,
		destination:     destination,
		sourceAuth:      sourceAuth,
		destinationAuth: destinationAuth,
		osFilterList:    opts.OSFilterList,
		archFilterList:  opts.ArchFilterList,
		attestationMode: opts.AttestationMode,
		forceUpdate:     opts.ForceUpdate,
		blobCache:       opts.BlobCache,
		blobDedup:       opts.BlobDedup,
		blobSem:         opts.BlobSem,
		transfer:        opts.Transfer,
		syncCache:       opts.SyncCache,
		cacheMode:       opts.CacheMode,
		cacheTTL:        opts.CacheTTL,
	}
}

func (u *URLTask) Run(ctx context.Context) ([]Task, string, error) {
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}

	cacheKey := cache.Key(u.source.String(), u.destination.String(),
		u.osFilterList, u.archFilterList, string(u.attestationMode))

	// Fast path 1: TTL cache hit skips with zero network requests.
	if !u.forceUpdate && u.syncCache != nil {
		if entry, ok := u.syncCache.Get(cacheKey); ok {
			if u.cacheMode == cache.ModeTTL && u.cacheTTL > 0 && time.Since(entry.SyncedAt) < u.cacheTTL {
				return nil, "skip synchronization because cache entry is fresh (ttl)", nil
			}
		}
	}

	imageSource, err := sync.NewLazyImageSource(ctx, u.source.GetRegistry(), u.source.GetRepo(), u.source.GetTagOrDigest(),
		u.sourceAuth.Username, u.sourceAuth.Password, u.sourceAuth.Insecure, u.blobCache)
	if err != nil {
		return nil, "", fmt.Errorf("generate %s image source error: %w", u.source.String(), err)
	}
	imageSource.SetRegistriesConf(u.transfer.RegistriesConf, u.transfer.RegistriesConfDir)

	// Fast path 2: Digest cache hit verifies source digest via a lightweight HEAD request
	// without downloading manifests or opening the destination registry.
	if !u.forceUpdate && u.syncCache != nil {
		if entry, ok := u.syncCache.Get(cacheKey); ok && entry.SourceDigest != "" {
			if u.cacheTTL == 0 || time.Since(entry.SyncedAt) < u.cacheTTL {
				SetStage(ctx, "head-source-digest")
				headCtx, headCancel := withOptionalTimeout(ctx, u.transfer.MetaTimeout)
				liveDigest, headErr := imageSource.GetManifestDigestWithContext(headCtx)
				headCancel()
				if headErr == nil && liveDigest != "" && liveDigest.String() == entry.SourceDigest {
					return nil, "skip synchronization because source digest matches cache", nil
				}
			}
		}
	}

	SetStage(ctx, "open-source")
	openSrcCtx, openSrcCancel := withOptionalTimeout(ctx, u.transfer.MetaTimeout)
	err = imageSource.EnsureOpenWithContext(openSrcCtx)
	openSrcCancel()
	if err != nil {
		return nil, "", fmt.Errorf("open %s image source error: %w", u.source.String(), err)
	}

	SetStage(ctx, "open-destination")
	imageDestination, err := sync.NewImageDestination(ctx, u.destination.GetRegistry(), u.destination.GetRepo(),
		u.destination.GetTagOrDigest(), u.destinationAuth.Username, u.destinationAuth.Password, u.destinationAuth.Insecure, u.blobCache)
	if err != nil {
		_ = imageSource.Close()
		return nil, "", fmt.Errorf("generate %s image destination error: %w", u.destination.String(), err)
	}

	tasks, msg, err := u.generateSyncTasks(ctx, imageSource, imageDestination, cacheKey)
	if err != nil || len(tasks) == 0 {
		_ = imageSource.Close()
		_ = imageDestination.Close()
		if err != nil {
			return nil, "", fmt.Errorf("failed to generate manifest/blob tasks: %w", err)
		}
		return nil, msg, nil
	}

	return tasks, msg, nil
}

func (u *URLTask) GetPrimary() Task {
	return nil
}

func (u *URLTask) Runnable() bool {
	return true
}

func (u *URLTask) ReleaseOnce() bool {
	return true
}

func (u *URLTask) GetSource() *sync.ImageSource {
	return nil
}

func (u *URLTask) GetDestination() *sync.ImageDestination {
	return nil
}

func (u *URLTask) String() string {
	return fmt.Sprintf("generating sync tasks from %s to %s", u.source, u.destination)
}

func (u *URLTask) Type() Type {
	return URLType
}

// generateSyncTasks generates blob/manifest tasks recursively.
func (u *URLTask) generateSyncTasks(ctx context.Context, source *sync.ImageSource, destination *sync.ImageDestination,
	cacheKey string) ([]Task, string, error) {
	SetStage(ctx, "get-manifest")
	mfstCtx, mfstCancel := withOptionalTimeout(ctx, u.transfer.MetaTimeout)
	manifestBytes, manifestType, err := source.GetManifestWithContext(mfstCtx)
	mfstCancel()
	if err != nil {
		return nil, "", fmt.Errorf("failed to get manifest: %w", err)
	}

	SetStage(ctx, "parse-manifest-tree")
	rootNode, err := sync.GenerateManifestTree(manifestBytes, manifestType,
		u.osFilterList, u.archFilterList, u.attestationMode, source, false)
	if err != nil {
		return nil, "", fmt.Errorf("failed to get manifest info: %w", err)
	}

	if rootNode == nil {
		return nil, "skip synchronization because no manifest fits platform filters", nil
	}

	srcDigest := digest.FromBytes(manifestBytes).String()
	dstDigest := digest.FromBytes(rootNode.Bytes).String()

	if !u.forceUpdate {
		SetStage(ctx, "check-dest-manifest")
		chkCtx, chkCancel := withOptionalTimeout(ctx, u.transfer.MetaTimeout)
		changed := destination.CheckManifestChangedWithContext(chkCtx, rootNode.Bytes, nil)
		chkCancel()
		if !changed {
			if u.syncCache != nil {
				u.syncCache.Set(cacheKey, cache.Entry{
					SourceDigest: srcDigest,
					DestDigest:   dstDigest,
					MediaType:    manifestType,
					SyncedAt:     time.Now().UTC(),
				})
			}
			return nil, "skip synchronization because destination image exists", nil
		}
	}

	rootTask := NewManifestTask(nil, source, destination, nil, rootNode.Bytes, nil, u.transfer.MetaTimeout)
	rootTask.onComplete = func() {
		if u.syncCache != nil {
			u.syncCache.Set(cacheKey, cache.Entry{
				SourceDigest: srcDigest,
				DestDigest:   dstDigest,
				MediaType:    manifestType,
				SyncedAt:     time.Now().UTC(),
			})
		}
		_ = source.Close()
		_ = destination.Close()
	}

	var ignoredSubManifests []string
	leafTasks, err := u.buildSubtasksForNode(ctx, rootNode, rootTask, source, destination, &ignoredSubManifests)
	if err != nil {
		return nil, "", err
	}

	var resultMsg string
	if len(ignoredSubManifests) > 0 {
		resultMsg = fmt.Sprintf("%v sub manifests in the list are ignored: %v", len(ignoredSubManifests),
			strings.Join(ignoredSubManifests, ", "))
	}

	return leafTasks, resultMsg, nil
}

func (u *URLTask) buildSubtasksForNode(ctx context.Context, node *sync.ManifestInfo, currentTask *ManifestTask,
	source *sync.ImageSource, destination *sync.ImageDestination, ignoredSubManifests *[]string) ([]Task, error) {
	if !node.IsList {
		blobItems, err := source.GetBlobInfos(node.Obj)
		if err != nil {
			return nil, fmt.Errorf("failed to get blob infos: %w", err)
		}

		currentTask.counter = concurrent.NewCounter(len(blobItems), len(blobItems))
		if len(blobItems) == 0 {
			return []Task{currentTask}, nil
		}

		tasks := make([]Task, 0, len(blobItems))
		for _, item := range blobItems {
			tasks = append(tasks, NewBlobTask(currentTask, item.Info, item.IsConfig, u.blobDedup, u.blobSem, u.transfer))
		}
		return tasks, nil
	}

	var leafTasks []Task
	neededChildren := 0

	for _, child := range node.Children {
		if child.Digest != nil && !u.forceUpdate {
			chkCtx, chkCancel := withOptionalTimeout(ctx, u.transfer.MetaTimeout)
			changed := destination.CheckManifestChangedWithContext(chkCtx, child.Bytes, child.Digest)
			chkCancel()
			if !changed {
				*ignoredSubManifests = append(*ignoredSubManifests, child.Digest.String())
				continue
			}
		}

		neededChildren++
		childTask := NewManifestTask(currentTask, source, destination, nil, child.Bytes, child.Digest, u.transfer.MetaTimeout)
		childLeaves, err := u.buildSubtasksForNode(ctx, child, childTask, source, destination, ignoredSubManifests)
		if err != nil {
			return nil, err
		}
		leafTasks = append(leafTasks, childLeaves...)
	}

	currentTask.counter = concurrent.NewCounter(neededChildren, neededChildren)
	if neededChildren == 0 {
		// All sub-manifests already exist at destination; push the top-level list/index directly.
		return []Task{currentTask}, nil
	}

	return leafTasks, nil
}
