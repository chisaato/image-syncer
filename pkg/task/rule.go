package task

import (
	"context"
	"fmt"
	"time"

	"github.com/AliyunContainerService/image-syncer/pkg/cache"
	"github.com/AliyunContainerService/image-syncer/pkg/sync"
	"github.com/AliyunContainerService/image-syncer/pkg/utils"
	"github.com/AliyunContainerService/image-syncer/pkg/utils/types"
	imgtypes "go.podman.io/image/v5/types"
)

// RuleTask analyzes an image config rule ("src:dst") and generates URLTask(s).
type RuleTask struct {
	source      string
	destination string

	osFilterList, archFilterList []string
	attestationMode              sync.AttestationMode

	getAuthFunc func(repository string) types.Auth
	tagMatcher  func(tag string) bool

	forceUpdate bool

	blobCache imgtypes.BlobInfoCache
	blobDedup *sync.BlobDeduplicator
	blobSem   chan struct{}
	transfer  TransferOptions

	syncCache *cache.SyncCache
	cacheMode cache.Mode
	cacheTTL  time.Duration
}

// RuleOptions configures runtime policies and shared helpers for a RuleTask.
type RuleOptions struct {
	OSFilterList    []string
	ArchFilterList  []string
	AttestationMode sync.AttestationMode
	GetAuthFunc     func(repository string) types.Auth
	TagMatcher      func(tag string) bool
	ForceUpdate     bool
	BlobCache       imgtypes.BlobInfoCache
	BlobDedup       *sync.BlobDeduplicator
	BlobSem         chan struct{}
	Transfer        TransferOptions
	SyncCache       *cache.SyncCache
	CacheMode       cache.Mode
	CacheTTL        time.Duration
}

func NewRuleTask(source, destination string, opts RuleOptions) (*RuleTask, error) {
	if source == "" {
		return nil, fmt.Errorf("source url should not be empty")
	}

	if destination == "" {
		return nil, fmt.Errorf("destination url should not be empty")
	}

	return &RuleTask{
		source:          source,
		destination:     destination,
		getAuthFunc:     opts.GetAuthFunc,
		tagMatcher:      opts.TagMatcher,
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
	}, nil
}

func (r *RuleTask) Run(ctx context.Context) ([]Task, string, error) {
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}

	// if source tag is not specific, get all tags of this source repo
	sourceURLs, err := utils.GenerateRepoURLs(r.source, func(sourceRegistry, sourceRepository string) ([]string, error) {
		return r.listAllTags(ctx, sourceRegistry, sourceRepository)
	})
	if err != nil {
		return nil, "", fmt.Errorf("source url %s format error: %w", r.source, err)
	}

	// if destination tags or digest is not specific, reuse tags or digest of sourceURLs
	destinationURLs, err := utils.GenerateRepoURLs(r.destination, func(registry, repository string) ([]string, error) {
		result := make([]string, 0, len(sourceURLs))
		for _, item := range sourceURLs {
			result = append(result, item.GetTagOrDigest())
		}
		return result, nil
	})
	if err != nil {
		return nil, "", fmt.Errorf("destination url %s format error: %w", r.destination, err)
	}

	if err = checkSourceAndDestinationURLs(sourceURLs, destinationURLs); err != nil {
		return nil, "", fmt.Errorf("failed to check source and destination urls for %s:%s: %w",
			r.source, r.destination, err)
	}

	results := make([]Task, 0, len(sourceURLs))
	for index, s := range sourceURLs {
		results = append(results,
			NewURLTask(s, destinationURLs[index],
				r.getAuthFunc(s.GetURLWithoutTagOrDigest()),
				r.getAuthFunc(destinationURLs[index].GetURLWithoutTagOrDigest()),
				URLOptions{
					OSFilterList:    r.osFilterList,
					ArchFilterList:  r.archFilterList,
					AttestationMode: r.attestationMode,
					ForceUpdate:     r.forceUpdate,
					BlobCache:       r.blobCache,
					BlobDedup:       r.blobDedup,
					BlobSem:         r.blobSem,
					Transfer:        r.transfer,
					SyncCache:       r.syncCache,
					CacheMode:       r.cacheMode,
					CacheTTL:        r.cacheTTL,
				},
			),
		)
	}

	return results, "", nil
}

func (r *RuleTask) GetPrimary() Task {
	return nil
}

func (r *RuleTask) Runnable() bool {
	return true
}

func (r *RuleTask) ReleaseOnce() bool {
	return true
}

func (r *RuleTask) GetSource() *sync.ImageSource {
	return nil
}

func (r *RuleTask) GetDestination() *sync.ImageDestination {
	return nil
}

func (r *RuleTask) String() string {
	return fmt.Sprintf("analyzing image rule for %s -> %s", r.source, r.destination)
}

func (r *RuleTask) Type() Type {
	return RuleType
}

func (r *RuleTask) listAllTags(ctx context.Context, sourceRegistry, sourceRepository string) ([]string, error) {
	auth := r.getAuthFunc(sourceRegistry + "/" + sourceRepository)

	imageSource, err := sync.NewLazyImageSource(ctx, sourceRegistry, sourceRepository, "",
		auth.Username, auth.Password, auth.Insecure, r.blobCache)
	if err != nil {
		return nil, fmt.Errorf("generate %s image source error: %w", sourceRegistry+"/"+sourceRepository, err)
	}
	imageSource.SetRegistriesConf(r.transfer.RegistriesConf, r.transfer.RegistriesConfDir)
	defer imageSource.Close()

	tags, err := imageSource.GetSourceRepoTags()
	if err != nil {
		return nil, err
	}
	if r.tagMatcher == nil {
		return tags, nil
	}
	filtered := make([]string, 0, len(tags))
	for _, t := range tags {
		if r.tagMatcher(t) {
			filtered = append(filtered, t)
		}
	}
	return filtered, nil
}

func checkSourceAndDestinationURLs(sourceURLs, destinationURLs []*utils.RepoURL) error {
	if len(sourceURLs) != len(destinationURLs) {
		return fmt.Errorf("the number of tags of source and destination is not matched")
	}

	// digest must be the same
	if len(sourceURLs) == 1 && sourceURLs[0].HasDigest() && destinationURLs[0].HasDigest() {
		if sourceURLs[0].GetTagOrDigest() != destinationURLs[0].GetTagOrDigest() {
			return fmt.Errorf("the digest of source and destination must match")
		}
	}

	return nil
}
