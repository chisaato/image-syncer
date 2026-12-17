package sync

import (
	"fmt"
	"io"
	"strings"

	"github.com/opencontainers/go-digest"
	specsv1 "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/tidwall/gjson"
	"go.podman.io/image/v5/manifest"
	"go.podman.io/image/v5/types"
)

// AttestationMode controls how Buildx / OCI attestation manifests in an OCI Image Index are handled.
type AttestationMode string

const (
	// AttestationFollow keeps all attestations when no platform filter is active,
	// or keeps only attestations referencing a retained platform manifest when filters are active.
	AttestationFollow AttestationMode = "follow"
	// AttestationKeep keeps all attestation manifests regardless of platform filters.
	AttestationKeep AttestationMode = "keep"
	// AttestationDrop removes all attestation manifests from OCI Image Indexes.
	AttestationDrop AttestationMode = "drop"
)

// ParseAttestationMode validates and normalizes an attestation mode string.
func ParseAttestationMode(mode string) (AttestationMode, error) {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "", string(AttestationFollow):
		return AttestationFollow, nil
	case string(AttestationKeep):
		return AttestationKeep, nil
	case string(AttestationDrop):
		return AttestationDrop, nil
	default:
		return "", fmt.Errorf("invalid attestation mode %q, expected one of: follow, keep, drop", mode)
	}
}

// ManifestFetcher abstracts remote manifest and blob reads for manifest tree resolution.
type ManifestFetcher interface {
	GetManifestByDigest(d *digest.Digest) ([]byte, string, error)
	GetABlob(blobInfo types.BlobInfo) (io.ReadCloser, int64, error)
}

// ManifestInfo represents a manifest node (single manifest or list/index with Children).
type ManifestInfo struct {
	Obj       manifest.Manifest
	IsList    bool
	Digest    *digest.Digest
	Bytes     []byte
	MediaType string
	Children  []*ManifestInfo
}

// GenerateManifestTree parses manifestBytes of manifestType, applies platform and attestation filters,
// and resolves any nested manifest lists / OCI indexes into a tree of ManifestInfo nodes.
// Returns (nil, nil) when no manifest matches the active filters.
func GenerateManifestTree(manifestBytes []byte, manifestType string, osFilterList, archFilterList []string,
	attestationMode AttestationMode, fetcher ManifestFetcher, hasParent bool) (*ManifestInfo, error) {
	if attestationMode == "" {
		attestationMode = AttestationFollow
	}

	switch manifestType {
	case manifest.DockerV2Schema2MediaType:
		manifestObj, err := manifest.Schema2FromManifest(manifestBytes)
		if err != nil {
			return nil, err
		}

		// Platform info is stored in the config blob for single-arch Schema2 manifests.
		if !hasParent && (len(osFilterList) > 0 || len(archFilterList) > 0) && manifestObj.ConfigInfo().Digest != "" {
			platform, err := readPlatformFromConfigBlob(fetcher, manifestObj.ConfigInfo())
			if err != nil {
				return nil, err
			}
			if !platformValidate(osFilterList, archFilterList, platform) {
				return nil, nil
			}
		}

		return &ManifestInfo{
			Obj:       manifestObj,
			Bytes:     manifestBytes,
			MediaType: manifestType,
		}, nil

	case manifest.DockerV2Schema1MediaType, manifest.DockerV2Schema1SignedMediaType:
		manifestObj, err := manifest.Schema1FromManifest(manifestBytes)
		if err != nil {
			return nil, err
		}

		// Schema v1 only carries architecture.
		if !hasParent && !platformValidate(osFilterList, archFilterList,
			&manifest.Schema2PlatformSpec{Architecture: manifestObj.Architecture}) {
			return nil, nil
		}

		return &ManifestInfo{
			Obj:       manifestObj,
			Bytes:     manifestBytes,
			MediaType: manifestType,
		}, nil

	case specsv1.MediaTypeImageManifest:
		manifestObj, err := manifest.OCI1FromManifest(manifestBytes)
		if err != nil {
			return nil, err
		}

		// Filter single-arch OCI image manifests by reading config blob unless it is an OCI 1.1 artifact
		// or uses the empty config media type.
		cfg := manifestObj.ConfigInfo()
		if !hasParent && (len(osFilterList) > 0 || len(archFilterList) > 0) &&
			manifestObj.ArtifactType == "" && cfg.Digest != "" && cfg.MediaType != specsv1.MediaTypeEmptyJSON {
			platform, err := readPlatformFromConfigBlob(fetcher, cfg)
			if err != nil {
				return nil, err
			}
			if !platformValidate(osFilterList, archFilterList, platform) {
				return nil, nil
			}
		}

		return &ManifestInfo{
			Obj:       manifestObj,
			Bytes:     manifestBytes,
			MediaType: manifestType,
		}, nil

	case manifest.DockerV2ListMediaType:
		manifestSchemaListObj, err := manifest.Schema2ListFromManifest(manifestBytes)
		if err != nil {
			return nil, err
		}

		var filteredDescriptors []manifest.Schema2ManifestDescriptor
		var children []*ManifestInfo
		modified := false

		for _, manifestDescriptorElem := range manifestSchemaListObj.Manifests {
			if !platformValidate(osFilterList, archFilterList, &manifestDescriptorElem.Platform) {
				modified = true
				continue
			}

			mfstBytes, mfstType, err := fetcher.GetManifestByDigest(&manifestDescriptorElem.Digest)
			if err != nil {
				return nil, err
			}

			subNode, err := GenerateManifestTree(mfstBytes, mfstType,
				osFilterList, archFilterList, attestationMode, fetcher, true)
			if err != nil {
				return nil, err
			}
			if subNode == nil {
				modified = true
				continue
			}

			subDigest := digest.FromBytes(subNode.Bytes)
			if subDigest != manifestDescriptorElem.Digest {
				manifestDescriptorElem.Digest = subDigest
				manifestDescriptorElem.Size = int64(len(subNode.Bytes))
				modified = true
			}
			d := manifestDescriptorElem.Digest
			subNode.Digest = &d

			filteredDescriptors = append(filteredDescriptors, manifestDescriptorElem)
			children = append(children, subNode)
		}

		if len(filteredDescriptors) == 0 {
			return nil, nil
		}

		outBytes := manifestBytes
		if modified || len(filteredDescriptors) != len(manifestSchemaListObj.Manifests) {
			manifestSchemaListObj.Manifests = filteredDescriptors
			outBytes, err = manifestSchemaListObj.Serialize()
			if err != nil {
				return nil, err
			}
		}

		return &ManifestInfo{
			IsList:    true,
			Bytes:     outBytes,
			MediaType: manifestType,
			Children:  children,
		}, nil

	case specsv1.MediaTypeImageIndex:
		ociIndexesObj, err := manifest.OCI1IndexFromManifest(manifestBytes)
		if err != nil {
			return nil, err
		}

		hasFilter := len(osFilterList) > 0 || len(archFilterList) > 0
		keep := make([]bool, len(ociIndexesObj.Manifests))
		keptDigests := make(map[string]struct{}, len(ociIndexesObj.Manifests))

		// Pass 1: evaluate non-attestation descriptors against platform filters.
		for index, descriptor := range ociIndexesObj.Manifests {
			if isAttestationDescriptor(descriptor) {
				continue
			}

			var plat manifest.Schema2PlatformSpec
			if descriptor.Platform != nil {
				plat = manifest.Schema2PlatformSpec{
					Architecture: descriptor.Platform.Architecture,
					OS:           descriptor.Platform.OS,
					Variant:      descriptor.Platform.Variant,
					OSVersion:    descriptor.Platform.OSVersion,
				}
			}

			if !platformValidate(osFilterList, archFilterList, &plat) {
				continue
			}

			keep[index] = true
			keptDigests[descriptor.Digest.String()] = struct{}{}
		}

		// Pass 2: evaluate attestation descriptors according to AttestationMode.
		for index, descriptor := range ociIndexesObj.Manifests {
			if !isAttestationDescriptor(descriptor) {
				continue
			}

			switch attestationMode {
			case AttestationDrop:
				keep[index] = false
			case AttestationKeep:
				keep[index] = true
			case AttestationFollow:
				if !hasFilter {
					keep[index] = true
				} else if refDigest, ok := descriptor.Annotations["vnd.docker.reference.digest"]; ok {
					_, keep[index] = keptDigests[refDigest]
				}
			}
		}

		var filteredDescriptors []specsv1.Descriptor
		var children []*ManifestInfo
		modified := false

		// Pass 3: fetch and build child nodes in original order.
		for index, descriptor := range ociIndexesObj.Manifests {
			if !keep[index] {
				modified = true
				continue
			}

			mfstBytes, mfstType, innerErr := fetcher.GetManifestByDigest(&descriptor.Digest)
			if innerErr != nil {
				return nil, innerErr
			}

			subNode, innerErr := GenerateManifestTree(mfstBytes, mfstType,
				osFilterList, archFilterList, attestationMode, fetcher, true)
			if innerErr != nil {
				return nil, innerErr
			}
			if subNode == nil {
				modified = true
				continue
			}

			subDigest := digest.FromBytes(subNode.Bytes)
			if subDigest != descriptor.Digest {
				descriptor.Digest = subDigest
				descriptor.Size = int64(len(subNode.Bytes))
				modified = true
			}
			d := descriptor.Digest
			subNode.Digest = &d

			filteredDescriptors = append(filteredDescriptors, descriptor)
			children = append(children, subNode)
		}

		if len(filteredDescriptors) == 0 {
			return nil, nil
		}

		outBytes := manifestBytes
		if modified || len(filteredDescriptors) != len(ociIndexesObj.Manifests) {
			ociIndexesObj.Manifests = filteredDescriptors
			outBytes, err = ociIndexesObj.Serialize()
			if err != nil {
				return nil, err
			}
		}

		return &ManifestInfo{
			IsList:    true,
			Bytes:     outBytes,
			MediaType: manifestType,
			Children:  children,
		}, nil

	default:
		return nil, fmt.Errorf("unsupported manifest type: %v", manifestType)
	}
}

func readPlatformFromConfigBlob(fetcher ManifestFetcher, cfg types.BlobInfo) (*manifest.Schema2PlatformSpec, error) {
	blob, _, err := fetcher.GetABlob(cfg)
	if err != nil {
		return nil, err
	}
	defer blob.Close()

	bytes, err := io.ReadAll(blob)
	if err != nil {
		return nil, err
	}

	results := gjson.GetManyBytes(bytes, "architecture", "os", "variant")
	return &manifest.Schema2PlatformSpec{
		Architecture: results[0].String(),
		OS:           results[1].String(),
		Variant:      results[2].String(),
	}, nil
}

func isAttestationDescriptor(desc specsv1.Descriptor) bool {
	if desc.Annotations != nil && desc.Annotations["vnd.docker.reference.type"] == "attestation-manifest" {
		return true
	}
	if desc.Platform != nil && desc.Platform.OS == "unknown" && desc.Platform.Architecture == "unknown" {
		return true
	}
	return false
}

// compare first:second to pat, second is optional
func colonMatch(pat string, first string, second string) bool {
	if strings.Index(pat, first) != 0 {
		return false
	}

	return len(first) == len(pat) || (pat[len(first)] == ':' && pat[len(first)+1:] == second)
}

// platformValidate matches platform selector according to the source image and its platform.
// If platform.OS is empty, osFilterList does not filter it out; same for platform.Architecture.
func platformValidate(osFilterList, archFilterList []string, platform *manifest.Schema2PlatformSpec) bool {
	if platform == nil {
		return true
	}

	osMatched := true
	archMatched := true

	if len(osFilterList) != 0 && platform.OS != "" {
		osMatched = false
		for _, o := range osFilterList {
			// match os:osversion
			if colonMatch(o, platform.OS, platform.OSVersion) {
				osMatched = true
			}
		}
	}

	if len(archFilterList) != 0 && platform.Architecture != "" {
		archMatched = false
		for _, a := range archFilterList {
			// match architecture:variant
			if colonMatch(a, platform.Architecture, platform.Variant) {
				archMatched = true
			}
		}
	}

	return osMatched && archMatched
}
