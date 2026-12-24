package sync

import (
	"context"
	"fmt"
	"io"
	"strings"

	"github.com/AliyunContainerService/image-syncer/pkg/utils"
	"github.com/opencontainers/go-digest"
	"go.podman.io/image/v5/docker"
	"go.podman.io/image/v5/manifest"
	"go.podman.io/image/v5/types"
)

// BlobItem pairs a BlobInfo with whether it is a manifest config blob.
type BlobItem struct {
	Info     types.BlobInfo
	IsConfig bool
}

// ImageSource is a reference to a remote image need to be pulled.
type ImageSource struct {
	ref       types.ImageReference
	source    types.ImageSource
	ctx       context.Context
	sysctx    *types.SystemContext
	blobCache types.BlobInfoCache

	// source image description
	registry    string
	repository  string
	tagOrDigest string
	username    string
	password    string
	insecure    bool
}

// NewImageSource creates and opens an ImageSource (when tagOrDigest is non-empty).
// If username or password is empty, access to repository will be anonymous.
func NewImageSource(ctx context.Context, registry, repository, tagOrDigest, username, password string,
	insecure bool, blobCache types.BlobInfoCache) (*ImageSource, error) {
	src, err := NewLazyImageSource(ctx, registry, repository, tagOrDigest, username, password, insecure, blobCache)
	if err != nil {
		return nil, err
	}

	if tagOrDigest != "" {
		if err := src.EnsureOpen(); err != nil {
			return nil, err
		}
	}

	return src, nil
}

// NewLazyImageSource creates an ImageSource without immediately opening a remote ImageSource session.
// Call EnsureOpen before fetching manifests or blobs; GetManifestDigest works without opening.
func NewLazyImageSource(ctx context.Context, registry, repository, tagOrDigest, username, password string,
	insecure bool, blobCache types.BlobInfoCache) (*ImageSource, error) {
	if strings.Contains(repository, ":") {
		return nil, fmt.Errorf("repository string should not include ':'")
	}

	if ctx == nil {
		ctx = context.Background()
	}
	if blobCache == nil {
		blobCache = NoCache
	}

	srcRef, err := docker.ParseReference("//" + registry + "/" + repository + utils.AttachConnectorToTagOrDigest(tagOrDigest))
	if err != nil {
		return nil, err
	}

	var sysctx *types.SystemContext
	if insecure {
		// source registry is http or self-signed tls service
		sysctx = &types.SystemContext{
			DockerInsecureSkipTLSVerify: types.OptionalBoolTrue,
		}
	} else {
		sysctx = &types.SystemContext{}
	}

	ctx = context.WithValue(ctx, utils.CTXKey("ImageSource"), repository)
	if username != "" && password != "" {
		sysctx.DockerAuthConfig = &types.DockerAuthConfig{
			Username: username,
			Password: password,
		}
	}

	return &ImageSource{
		ref:         srcRef,
		ctx:         ctx,
		sysctx:      sysctx,
		blobCache:   blobCache,
		registry:    registry,
		repository:  repository,
		tagOrDigest: tagOrDigest,
		username:    username,
		password:    password,
		insecure:    insecure,
	}, nil
}

// SetRegistriesConf configures Podman-compatible registries.conf file and/or drop-in directory
// on the underlying SystemContext so manifest pulls, single-stream pulls, and chunked pulls
// honor [[registry.mirror]] rules. Must be called before EnsureOpen.
func (i *ImageSource) SetRegistriesConf(confPath, confDir string) {
	if i == nil || i.sysctx == nil {
		return
	}
	if confPath != "" {
		i.sysctx.SystemRegistriesConfPath = confPath
	}
	if confDir != "" {
		i.sysctx.SystemRegistriesConfDirPath = confDir
	}
}

// EnsureOpen opens the underlying types.ImageSource if it has not been opened yet.
func (i *ImageSource) EnsureOpen() error {
	return i.EnsureOpenWithContext(i.ctx)
}

// EnsureOpenWithContext opens the underlying types.ImageSource using the provided context.
func (i *ImageSource) EnsureOpenWithContext(ctx context.Context) error {
	if i.source != nil {
		return nil
	}
	if i.tagOrDigest == "" {
		return fmt.Errorf("cannot open image source without specified tag or digest")
	}
	if ctx == nil {
		ctx = i.ctx
	}

	source, err := i.ref.NewImageSource(ctx, i.sysctx)
	if err != nil {
		return err
	}
	i.source = source
	return nil
}

// GetManifestDigest issues a lightweight HEAD request to obtain the top-level manifest digest.
func (i *ImageSource) GetManifestDigest() (digest.Digest, error) {
	return i.GetManifestDigestWithContext(i.ctx)
}

// GetManifestDigestWithContext issues a lightweight HEAD request using the provided context.
func (i *ImageSource) GetManifestDigestWithContext(ctx context.Context) (digest.Digest, error) {
	if i.tagOrDigest == "" {
		return "", fmt.Errorf("cannot get manifest digest without specified tag or digest")
	}
	if ctx == nil {
		ctx = i.ctx
	}
	return docker.GetDigest(ctx, i.sysctx, i.ref)
}

// GetManifest gets the top-level manifest file from source image.
func (i *ImageSource) GetManifest() ([]byte, string, error) {
	return i.GetManifestWithContext(i.ctx)
}

// GetManifestWithContext gets the top-level manifest file using the provided context.
func (i *ImageSource) GetManifestWithContext(ctx context.Context) ([]byte, string, error) {
	if ctx == nil {
		ctx = i.ctx
	}
	if err := i.EnsureOpenWithContext(ctx); err != nil {
		return nil, "", fmt.Errorf("cannot get manifest file: %w", err)
	}
	return i.source.GetManifest(ctx, nil)
}

// GetManifestByDigest gets a specific manifest (e.g. a sub-manifest in a list/index) by digest.
func (i *ImageSource) GetManifestByDigest(d *digest.Digest) ([]byte, string, error) {
	return i.GetManifestByDigestWithContext(i.ctx, d)
}

// GetManifestByDigestWithContext gets a specific manifest by digest using the provided context.
func (i *ImageSource) GetManifestByDigestWithContext(ctx context.Context, d *digest.Digest) ([]byte, string, error) {
	if ctx == nil {
		ctx = i.ctx
	}
	if err := i.EnsureOpenWithContext(ctx); err != nil {
		return nil, "", fmt.Errorf("cannot get manifest file: %w", err)
	}
	return i.source.GetManifest(ctx, d)
}

// GetBlobInfos gets blob infos (layers and config) from non-list type manifests.
func (i *ImageSource) GetBlobInfos(manifestObjSlice ...manifest.Manifest) ([]BlobItem, error) {
	if err := i.EnsureOpen(); err != nil {
		return nil, fmt.Errorf("cannot get blobs: %w", err)
	}

	var srcBlobs []BlobItem
	for _, manifestObj := range manifestObjSlice {
		blobInfos := manifestObj.LayerInfos()
		for _, l := range blobInfos {
			srcBlobs = append(srcBlobs, BlobItem{Info: l.BlobInfo, IsConfig: false})
		}
		// append config blob info
		configBlob := manifestObj.ConfigInfo()
		if configBlob.Digest != "" {
			srcBlobs = append(srcBlobs, BlobItem{Info: configBlob, IsConfig: true})
		}
	}

	return srcBlobs, nil
}

// GetABlob gets a blob from remote image.
func (i *ImageSource) GetABlob(blobInfo types.BlobInfo) (io.ReadCloser, int64, error) {
	return i.GetABlobWithContext(i.ctx, blobInfo)
}

// GetABlobWithContext gets a blob from remote image using the provided context.
func (i *ImageSource) GetABlobWithContext(ctx context.Context, blobInfo types.BlobInfo) (io.ReadCloser, int64, error) {
	if ctx == nil {
		ctx = i.ctx
	}
	if err := i.EnsureOpenWithContext(ctx); err != nil {
		return nil, 0, err
	}
	return i.source.GetBlob(ctx, types.BlobInfo{
		Digest:    blobInfo.Digest,
		URLs:      blobInfo.URLs,
		MediaType: blobInfo.MediaType,
		Size:      -1,
	}, i.blobCache)
}

// Close closes an ImageSource safely.
func (i *ImageSource) Close() error {
	if i == nil || i.source == nil {
		return nil
	}
	err := i.source.Close()
	i.source = nil
	return err
}

// GetRegistry returns the registry of an ImageSource.
func (i *ImageSource) GetRegistry() string {
	return i.registry
}

// GetRepository returns the repository of an ImageSource.
func (i *ImageSource) GetRepository() string {
	return i.repository
}

// GetTagOrDigest returns the tag or digest of an ImageSource.
func (i *ImageSource) GetTagOrDigest() string {
	return i.tagOrDigest
}

func (i *ImageSource) String() string {
	return i.registry + "/" + i.repository + utils.AttachConnectorToTagOrDigest(i.tagOrDigest)
}

// GetSourceRepoTags gets all the tags of a repository which ImageSource belongs to.
func (i *ImageSource) GetSourceRepoTags() ([]string, error) {
	// this function works even when tagOrDigest is empty
	return docker.GetRepositoryTags(i.ctx, i.sysctx, i.ref)
}
