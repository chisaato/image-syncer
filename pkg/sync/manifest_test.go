package sync

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"testing"

	"github.com/opencontainers/go-digest"
	specsv1 "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.podman.io/image/v5/manifest"
	"go.podman.io/image/v5/types"
)

type fakeFetcher struct {
	manifests map[string]struct {
		bytes     []byte
		mediaType string
	}
	blobs map[string][]byte
}

func newFakeFetcher() *fakeFetcher {
	return &fakeFetcher{
		manifests: make(map[string]struct {
			bytes     []byte
			mediaType string
		}),
		blobs: make(map[string][]byte),
	}
}

func (f *fakeFetcher) addBlob(data []byte) digest.Digest {
	d := digest.FromBytes(data)
	f.blobs[d.String()] = data
	return d
}

func (f *fakeFetcher) addManifest(data []byte, mediaType string) digest.Digest {
	d := digest.FromBytes(data)
	f.manifests[d.String()] = struct {
		bytes     []byte
		mediaType string
	}{bytes: data, mediaType: mediaType}
	return d
}

func (f *fakeFetcher) GetManifestByDigest(d *digest.Digest) ([]byte, string, error) {
	if d == nil {
		return nil, "", fmt.Errorf("nil digest")
	}
	m, ok := f.manifests[d.String()]
	if !ok {
		return nil, "", fmt.Errorf("manifest %s not found", d.String())
	}
	return m.bytes, m.mediaType, nil
}

func (f *fakeFetcher) GetABlob(blobInfo types.BlobInfo) (io.ReadCloser, int64, error) {
	b, ok := f.blobs[blobInfo.Digest.String()]
	if !ok {
		return nil, 0, fmt.Errorf("blob %s not found", blobInfo.Digest.String())
	}
	return io.NopCloser(bytes.NewReader(b)), int64(len(b)), nil
}

func makeOCIManifest(t *testing.T, f *fakeFetcher, osName, arch, variant string) ([]byte, digest.Digest) {
	t.Helper()
	cfgBytes, err := json.Marshal(map[string]string{
		"os":           osName,
		"architecture": arch,
		"variant":      variant,
	})
	require.NoError(t, err)
	cfgDigest := f.addBlob(cfgBytes)
	layerDigest := f.addBlob([]byte("layer-" + osName + "-" + arch))

	m := specsv1.Manifest{
		MediaType: specsv1.MediaTypeImageManifest,
		Config: specsv1.Descriptor{
			MediaType: specsv1.MediaTypeImageConfig,
			Digest:    cfgDigest,
			Size:      int64(len(cfgBytes)),
		},
		Layers: []specsv1.Descriptor{
			{
				MediaType: specsv1.MediaTypeImageLayerGzip,
				Digest:    layerDigest,
				Size:      int64(len("layer-" + osName + "-" + arch)),
			},
		},
	}
	m.SchemaVersion = 2
	b, err := json.Marshal(m)
	require.NoError(t, err)
	d := f.addManifest(b, specsv1.MediaTypeImageManifest)
	return b, d
}

func makeSchema2Manifest(t *testing.T, f *fakeFetcher, osName, arch string) ([]byte, digest.Digest) {
	t.Helper()
	cfgBytes, err := json.Marshal(map[string]string{
		"os":           osName,
		"architecture": arch,
	})
	require.NoError(t, err)
	cfgDigest := f.addBlob(cfgBytes)
	layerDigest := f.addBlob([]byte("s2-layer-" + osName + "-" + arch))

	raw := map[string]any{
		"schemaVersion": 2,
		"mediaType":     manifest.DockerV2Schema2MediaType,
		"config": map[string]any{
			"mediaType": manifest.DockerV2Schema2ConfigMediaType,
			"size":      len(cfgBytes),
			"digest":    cfgDigest.String(),
		},
		"layers": []map[string]any{
			{
				"mediaType": manifest.DockerV2Schema2LayerMediaType,
				"size":      len("s2-layer-" + osName + "-" + arch),
				"digest":    layerDigest.String(),
			},
		},
	}
	b, err := json.Marshal(raw)
	require.NoError(t, err)
	d := f.addManifest(b, manifest.DockerV2Schema2MediaType)
	return b, d
}

func TestGenerateManifestTree_SingleArchDockerAndOCI(t *testing.T) {
	f := newFakeFetcher()
	s2Bytes, _ := makeSchema2Manifest(t, f, "linux", "amd64")
	ociBytes, _ := makeOCIManifest(t, f, "linux", "arm64", "")

	// Matching Schema2
	node, err := GenerateManifestTree(s2Bytes, manifest.DockerV2Schema2MediaType,
		[]string{"linux"}, []string{"amd64"}, AttestationFollow, f, false)
	require.NoError(t, err)
	require.NotNil(t, node)
	assert.Equal(t, s2Bytes, node.Bytes)

	// Non-matching Schema2
	node, err = GenerateManifestTree(s2Bytes, manifest.DockerV2Schema2MediaType,
		[]string{"linux"}, []string{"arm64"}, AttestationFollow, f, false)
	require.NoError(t, err)
	assert.Nil(t, node)

	// Matching single-arch OCI manifest
	node, err = GenerateManifestTree(ociBytes, specsv1.MediaTypeImageManifest,
		[]string{"linux"}, []string{"arm64"}, AttestationFollow, f, false)
	require.NoError(t, err)
	require.NotNil(t, node)
	assert.Equal(t, ociBytes, node.Bytes)

	// Non-matching single-arch OCI manifest
	node, err = GenerateManifestTree(ociBytes, specsv1.MediaTypeImageManifest,
		[]string{"linux"}, []string{"amd64"}, AttestationFollow, f, false)
	require.NoError(t, err)
	assert.Nil(t, node)
}

func TestGenerateManifestTree_OCIArtifactEmptyConfig(t *testing.T) {
	f := newFakeFetcher()
	emptyCfg := []byte("{}")
	cfgDigest := f.addBlob(emptyCfg)
	layerDigest := f.addBlob([]byte("helm-chart-tgz"))

	artManifest := specsv1.Manifest{
		MediaType:    specsv1.MediaTypeImageManifest,
		ArtifactType: "application/vnd.cncf.helm.chart.config.v1+json",
		Config: specsv1.Descriptor{
			MediaType: specsv1.MediaTypeEmptyJSON,
			Digest:    cfgDigest,
			Size:      int64(len(emptyCfg)),
		},
		Layers: []specsv1.Descriptor{
			{
				MediaType: "application/vnd.cncf.helm.chart.content.v1.tar+gzip",
				Digest:    layerDigest,
				Size:      int64(len("helm-chart-tgz")),
			},
		},
	}
	artManifest.SchemaVersion = 2
	b, err := json.Marshal(artManifest)
	require.NoError(t, err)

	// Even with os/arch filters active, OCI 1.1 artifacts must not be filtered out.
	node, err := GenerateManifestTree(b, specsv1.MediaTypeImageManifest,
		[]string{"linux"}, []string{"amd64"}, AttestationFollow, f, false)
	require.NoError(t, err)
	require.NotNil(t, node)
	assert.Equal(t, b, node.Bytes)
}

func TestGenerateManifestTree_DockerListPreservesBytesWhenUnfiltered(t *testing.T) {
	f := newFakeFetcher()
	amdBytes, amdDigest := makeSchema2Manifest(t, f, "linux", "amd64")
	armBytes, armDigest := makeSchema2Manifest(t, f, "linux", "arm64")

	// Intentionally include extra whitespace/formatting to verify original bytes are kept verbatim.
	rawList := fmt.Sprintf(`{
  "schemaVersion": 2,
  "mediaType": "%s",
  "manifests": [
    {
      "mediaType": "%s",
      "size": %d,
      "digest": "%s",
      "platform": { "architecture": "amd64", "os": "linux" }
    },
    {
      "mediaType": "%s",
      "size": %d,
      "digest": "%s",
      "platform": { "architecture": "arm64", "os": "linux" }
    }
  ]
}`, manifest.DockerV2ListMediaType,
		manifest.DockerV2Schema2MediaType, len(amdBytes), amdDigest.String(),
		manifest.DockerV2Schema2MediaType, len(armBytes), armDigest.String())

	// Unfiltered: exact byte preservation.
	node, err := GenerateManifestTree([]byte(rawList), manifest.DockerV2ListMediaType,
		nil, nil, AttestationFollow, f, false)
	require.NoError(t, err)
	require.NotNil(t, node)
	assert.True(t, node.IsList)
	assert.Equal(t, []byte(rawList), node.Bytes)
	assert.Len(t, node.Children, 2)

	// Filtered to arm64 only (verifies fixed os/arch parameter order!).
	node, err = GenerateManifestTree([]byte(rawList), manifest.DockerV2ListMediaType,
		[]string{"linux"}, []string{"arm64"}, AttestationFollow, f, false)
	require.NoError(t, err)
	require.NotNil(t, node)
	assert.Len(t, node.Children, 1)
	assert.Equal(t, armDigest, *node.Children[0].Digest)
}

func TestGenerateManifestTree_OCIIndexNilPlatformAndAttestations(t *testing.T) {
	f := newFakeFetcher()
	amdBytes, amdDigest := makeOCIManifest(t, f, "linux", "amd64", "")
	armBytes, armDigest := makeOCIManifest(t, f, "linux", "arm64", "")
	attAmdBytes, attAmdDigest := makeOCIManifest(t, f, "unknown", "unknown", "")
	attArmBytes, attArmDigest := makeOCIManifest(t, f, "unknown", "unknown", "")
	noPlatBytes, noPlatDigest := makeOCIManifest(t, f, "", "", "")

	idx := specsv1.Index{
		MediaType: specsv1.MediaTypeImageIndex,
		Manifests: []specsv1.Descriptor{
			{
				MediaType: specsv1.MediaTypeImageManifest,
				Digest:    amdDigest,
				Size:      int64(len(amdBytes)),
				Platform:  &specsv1.Platform{OS: "linux", Architecture: "amd64"},
			},
			{
				MediaType: specsv1.MediaTypeImageManifest,
				Digest:    armDigest,
				Size:      int64(len(armBytes)),
				Platform:  &specsv1.Platform{OS: "linux", Architecture: "arm64"},
			},
			{
				MediaType: specsv1.MediaTypeImageManifest,
				Digest:    attAmdDigest,
				Size:      int64(len(attAmdBytes)),
				Platform:  &specsv1.Platform{OS: "unknown", Architecture: "unknown"},
				Annotations: map[string]string{
					"vnd.docker.reference.type":   "attestation-manifest",
					"vnd.docker.reference.digest": amdDigest.String(),
				},
			},
			{
				MediaType: specsv1.MediaTypeImageManifest,
				Digest:    attArmDigest,
				Size:      int64(len(attArmBytes)),
				Platform:  &specsv1.Platform{OS: "unknown", Architecture: "unknown"},
				Annotations: map[string]string{
					"vnd.docker.reference.type":   "attestation-manifest",
					"vnd.docker.reference.digest": armDigest.String(),
				},
			},
			{
				// Nil Platform should never panic.
				MediaType: specsv1.MediaTypeImageManifest,
				Digest:    noPlatDigest,
				Size:      int64(len(noPlatBytes)),
				Platform:  nil,
			},
		},
	}
	idx.SchemaVersion = 2
	idxBytes, err := json.Marshal(idx)
	require.NoError(t, err)

	// Unfiltered + follow: keeps all 5 and preserves original bytes.
	node, err := GenerateManifestTree(idxBytes, specsv1.MediaTypeImageIndex,
		nil, nil, AttestationFollow, f, false)
	require.NoError(t, err)
	require.NotNil(t, node)
	assert.Equal(t, idxBytes, node.Bytes)
	assert.Len(t, node.Children, 5)

	// Filtered to amd64 + follow: keeps amd64, attAmd, and nil-platform descriptor (drops arm64 & attArm).
	node, err = GenerateManifestTree(idxBytes, specsv1.MediaTypeImageIndex,
		[]string{"linux"}, []string{"amd64"}, AttestationFollow, f, false)
	require.NoError(t, err)
	require.NotNil(t, node)
	var gotDigests []digest.Digest
	for _, c := range node.Children {
		gotDigests = append(gotDigests, *c.Digest)
	}
	assert.Equal(t, []digest.Digest{amdDigest, attAmdDigest, noPlatDigest}, gotDigests)

	// Filtered to amd64 + drop: removes all attestations.
	node, err = GenerateManifestTree(idxBytes, specsv1.MediaTypeImageIndex,
		[]string{"linux"}, []string{"amd64"}, AttestationDrop, f, false)
	require.NoError(t, err)
	require.NotNil(t, node)
	gotDigests = nil
	for _, c := range node.Children {
		gotDigests = append(gotDigests, *c.Digest)
	}
	assert.Equal(t, []digest.Digest{amdDigest, noPlatDigest}, gotDigests)

	// Filtered to amd64 + keep: retains both attestations.
	node, err = GenerateManifestTree(idxBytes, specsv1.MediaTypeImageIndex,
		[]string{"linux"}, []string{"amd64"}, AttestationKeep, f, false)
	require.NoError(t, err)
	require.NotNil(t, node)
	assert.Len(t, node.Children, 4)
}

func TestGenerateManifestTree_NestedOCIIndex(t *testing.T) {
	f := newFakeFetcher()
	amdBytes, amdDigest := makeOCIManifest(t, f, "linux", "amd64", "")
	armBytes, armDigest := makeOCIManifest(t, f, "linux", "arm64", "")

	childIdx := specsv1.Index{
		MediaType: specsv1.MediaTypeImageIndex,
		Manifests: []specsv1.Descriptor{
			{
				MediaType: specsv1.MediaTypeImageManifest,
				Digest:    amdDigest,
				Size:      int64(len(amdBytes)),
				Platform:  &specsv1.Platform{OS: "linux", Architecture: "amd64"},
			},
			{
				MediaType: specsv1.MediaTypeImageManifest,
				Digest:    armDigest,
				Size:      int64(len(armBytes)),
				Platform:  &specsv1.Platform{OS: "linux", Architecture: "arm64"},
			},
		},
	}
	childIdx.SchemaVersion = 2
	childIdxBytes, err := json.Marshal(childIdx)
	require.NoError(t, err)
	childIdxDigest := f.addManifest(childIdxBytes, specsv1.MediaTypeImageIndex)

	rootIdx := specsv1.Index{
		MediaType: specsv1.MediaTypeImageIndex,
		Manifests: []specsv1.Descriptor{
			{
				MediaType: specsv1.MediaTypeImageIndex,
				Digest:    childIdxDigest,
				Size:      int64(len(childIdxBytes)),
			},
		},
	}
	rootIdx.SchemaVersion = 2
	rootIdxBytes, err := json.Marshal(rootIdx)
	require.NoError(t, err)

	node, err := GenerateManifestTree(rootIdxBytes, specsv1.MediaTypeImageIndex,
		[]string{"linux"}, []string{"arm64"}, AttestationFollow, f, false)
	require.NoError(t, err)
	require.NotNil(t, node)
	require.True(t, node.IsList)
	require.Len(t, node.Children, 1)

	nested := node.Children[0]
	assert.True(t, nested.IsList)
	require.Len(t, nested.Children, 1)
	assert.Equal(t, armDigest, *nested.Children[0].Digest)
	// Parent descriptor digest must match updated child index bytes.
	assert.Equal(t, digest.FromBytes(nested.Bytes), *nested.Digest)
}
