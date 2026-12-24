package sync

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"reflect"
	"strings"

	"github.com/AliyunContainerService/image-syncer/pkg/utils"
	"github.com/AliyunContainerService/image-syncer/pkg/utils/auth"
	"github.com/opencontainers/go-digest"
	specsv1 "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/sirupsen/logrus"
	"go.podman.io/image/v5/docker"
	"go.podman.io/image/v5/manifest"
	"go.podman.io/image/v5/types"
)

// ImageDestination is a reference of a remote image we will push to.
type ImageDestination struct {
	ref         types.ImageReference
	destination types.ImageDestination
	ctx         context.Context
	sysctx      *types.SystemContext
	blobCache   types.BlobInfoCache

	// destination image description
	registry    string
	repository  string
	tagOrDigest string
}

// NewImageDestination generates an ImageDestination by repository, the repository string must include tag or digest.
// If username or password is empty, access to repository will be anonymous.
func NewImageDestination(ctx context.Context, registry, repository, tagOrDigest, username, password string,
	insecure bool, blobCache types.BlobInfoCache) (*ImageDestination, error) {
	if strings.Contains(repository, ":") {
		return nil, fmt.Errorf("repository string should not include ':'")
	}

	if ctx == nil {
		ctx = context.Background()
	}
	if blobCache == nil {
		blobCache = NoCache
	}

	// if tagOrDigest is empty, will attach to the "latest" tag
	destRef, err := docker.ParseReference("//" + registry + "/" + repository + utils.AttachConnectorToTagOrDigest(tagOrDigest))
	if err != nil {
		return nil, err
	}

	var sysctx *types.SystemContext
	if insecure {
		// destination registry is http or self-signed tls service
		sysctx = &types.SystemContext{
			DockerInsecureSkipTLSVerify: types.OptionalBoolTrue,
		}
	} else {
		sysctx = &types.SystemContext{}
	}

	ctx = context.WithValue(ctx, utils.CTXKey("ImageDestination"), repository)
	if username != "" && password != "" {
		if auth.IsGCRPermanentServiceAccountToken(registry, username) {
			logrus.Infof("Getting oauth2 token for %s...", username)
			token, expiry, err := auth.GCPTokenFromCreds(password)
			if err != nil {
				return nil, err
			}

			logrus.Infof("oauth2 token expiry: %s", expiry)
			password = token
			username = "oauth2accesstoken"
		}
		sysctx.DockerAuthConfig = &types.DockerAuthConfig{
			Username: username,
			Password: password,
		}
	}

	destination, err := destRef.NewImageDestination(ctx, sysctx)
	if err != nil {
		return nil, err
	}

	return &ImageDestination{
		ref:         destRef,
		destination: destination,
		ctx:         ctx,
		sysctx:      sysctx,
		blobCache:   blobCache,
		registry:    registry,
		repository:  repository,
		tagOrDigest: tagOrDigest,
	}, nil
}

// PushManifest pushes a manifest file to destination image.
// If instanceDigest is not nil, it contains a digest of the specific manifest instance to write the manifest for.
func (i *ImageDestination) PushManifest(manifestByte []byte, instanceDigest *digest.Digest) error {
	return i.PushManifestWithContext(i.ctx, manifestByte, instanceDigest)
}

// PushManifestWithContext pushes a manifest file using the provided context.
func (i *ImageDestination) PushManifestWithContext(ctx context.Context, manifestByte []byte, instanceDigest *digest.Digest) error {
	if ctx == nil {
		ctx = i.ctx
	}
	return i.destination.PutManifest(ctx, manifestByte, instanceDigest)
}

// CheckManifestChanged checks if manifest of specified tag or digest has changed.
func (i *ImageDestination) CheckManifestChanged(destManifestBytes []byte, instanceDigest *digest.Digest) bool {
	return i.CheckManifestChangedWithContext(i.ctx, destManifestBytes, instanceDigest)
}

// CheckManifestChangedWithContext checks if manifest of specified tag or digest has changed using ctx.
func (i *ImageDestination) CheckManifestChangedWithContext(ctx context.Context, destManifestBytes []byte, instanceDigest *digest.Digest) bool {
	existManifestBytes := i.GetManifestWithContext(ctx, instanceDigest)
	return !manifestEqual(existManifestBytes, destManifestBytes)
}

// GetManifest retrieves the remote manifest (and recursively verifies sub-manifests exist for list/index types).
func (i *ImageDestination) GetManifest(instanceDigest *digest.Digest) []byte {
	return i.GetManifestWithContext(i.ctx, instanceDigest)
}

// GetManifestWithContext retrieves the remote manifest using ctx.
func (i *ImageDestination) GetManifestWithContext(ctx context.Context, instanceDigest *digest.Digest) []byte {
	if ctx == nil {
		ctx = i.ctx
	}
	var err error
	var srcRef types.ImageReference

	if instanceDigest != nil {
		manifestURL := i.registry + "/" + i.repository + utils.AttachConnectorToTagOrDigest(instanceDigest.String())

		// create source to check manifest
		srcRef, err = docker.ParseReference("//" + manifestURL)
		if err != nil {
			return nil
		}
	} else {
		srcRef = i.ref
	}

	source, err := srcRef.NewImageSource(ctx, i.sysctx)
	if err != nil {
		// if the source cannot be created, manifest does not exist
		return nil
	}
	defer source.Close()

	tManifestByte, mimeType, err := source.GetManifest(ctx, instanceDigest)
	if err != nil {
		// if error happens, it's considered that the manifest does not exist
		return nil
	}

	// Verify all sub-manifests referenced by a list or OCI index exist in destination.
	switch mimeType {
	case manifest.DockerV2ListMediaType:
		manifestSchemaListObj, err := manifest.Schema2ListFromManifest(tManifestByte)
		if err != nil {
			return nil
		}

		for _, manifestDescriptorElem := range manifestSchemaListObj.Manifests {
			mfstBytes := i.GetManifestWithContext(ctx, &manifestDescriptorElem.Digest)
			if mfstBytes == nil {
				return nil
			}
		}

	case specsv1.MediaTypeImageIndex:
		ociIndexesObj, err := manifest.OCI1IndexFromManifest(tManifestByte)
		if err != nil {
			return nil
		}

		for _, manifestDescriptorElem := range ociIndexesObj.Manifests {
			mfstBytes := i.GetManifestWithContext(ctx, &manifestDescriptorElem.Digest)
			if mfstBytes == nil {
				return nil
			}
		}
	}

	return tManifestByte
}

// PutABlob pushes a blob to destination image.
func (i *ImageDestination) PutABlob(blob io.ReadCloser, blobInfo types.BlobInfo, isConfig bool) error {
	return i.PutABlobWithContext(i.ctx, blob, blobInfo, isConfig)
}

// PutABlobWithContext pushes a blob to destination image using the provided context.
func (i *ImageDestination) PutABlobWithContext(ctx context.Context, blob io.ReadCloser, blobInfo types.BlobInfo, isConfig bool) error {
	defer blob.Close()
	if ctx == nil {
		ctx = i.ctx
	}

	_, err := i.destination.PutBlob(ctx, blob, types.BlobInfo{
		Digest:    blobInfo.Digest,
		Size:      blobInfo.Size,
		MediaType: blobInfo.MediaType,
	}, i.blobCache, isConfig)

	return err
}

// CheckBlobExist checks if a blob exists for destination and tries to reuse/mount existing blobs via blobCache.
func (i *ImageDestination) CheckBlobExist(blobInfo types.BlobInfo) (bool, error) {
	return i.CheckBlobExistWithContext(i.ctx, blobInfo)
}

// CheckBlobExistWithContext checks if a blob exists for destination using the provided context.
func (i *ImageDestination) CheckBlobExistWithContext(ctx context.Context, blobInfo types.BlobInfo) (bool, error) {
	if ctx == nil {
		ctx = i.ctx
	}
	exist, _, err := i.destination.TryReusingBlob(ctx, types.BlobInfo{
		Digest:    blobInfo.Digest,
		Size:      blobInfo.Size,
		MediaType: blobInfo.MediaType,
	}, i.blobCache, false)

	return exist, err
}

// Close closes an ImageDestination safely.
func (i *ImageDestination) Close() error {
	if i == nil || i.destination == nil {
		return nil
	}
	err := i.destination.Close()
	i.destination = nil
	return err
}

// GetRegistry returns the registry of an ImageDestination.
func (i *ImageDestination) GetRegistry() string {
	return i.registry
}

// GetRepository returns the repository of an ImageDestination.
func (i *ImageDestination) GetRepository() string {
	return i.repository
}

// GetTagOrDigest returns the tag or digest of an ImageDestination.
func (i *ImageDestination) GetTagOrDigest() string {
	return i.tagOrDigest
}

func (i *ImageDestination) String() string {
	return i.registry + "/" + i.repository + utils.AttachConnectorToTagOrDigest(i.tagOrDigest)
}

func manifestEqual(m1, m2 []byte) bool {
	var a map[string]interface{}
	var b map[string]interface{}

	if err := json.Unmarshal(m1, &a); err != nil {
		// Received an unexpected manifest retrieval result, return false to trigger a fallback to the push task.
		return false
	}
	if err := json.Unmarshal(m2, &b); err != nil {
		return false
	}

	return reflect.DeepEqual(a, b)
}
