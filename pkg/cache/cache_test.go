package cache

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCacheKeyDeterministic(t *testing.T) {
	k1 := Key("ghcr.io/a/b:v1", "ccr.ccs.tencentyun.com/x/b:v1",
		[]string{"windows", "linux"}, []string{"arm64", "amd64"}, "follow")
	k2 := Key("ghcr.io/a/b:v1", "ccr.ccs.tencentyun.com/x/b:v1",
		[]string{"linux", "windows"}, []string{"amd64", "arm64"}, "follow")
	k3 := Key("ghcr.io/a/b:v1", "ccr.ccs.tencentyun.com/x/b:v1",
		[]string{"linux", "windows"}, []string{"amd64", "arm64"}, "drop")

	assert.Equal(t, k1, k2)
	assert.NotEqual(t, k1, k3)
}

func TestLoadMissingAndCorrupted(t *testing.T) {
	dir := t.TempDir()

	// Missing file returns empty cache with nil error.
	c, err := Load(filepath.Join(dir, "missing.json"))
	require.NoError(t, err)
	assert.Equal(t, 0, c.Len())

	// Corrupted file returns empty cache + warning error.
	badPath := filepath.Join(dir, "corrupt.json")
	require.NoError(t, os.WriteFile(badPath, []byte("{not valid json"), 0644))
	c, err = Load(badPath)
	require.Error(t, err)
	assert.Equal(t, 0, c.Len())
}

func TestSaveAndReloadAtomic(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "nested", "sync-cache.json")

	c := New()
	// Unmodified cache should not write file.
	require.NoError(t, c.Save(path))
	_, statErr := os.Stat(path)
	assert.True(t, os.IsNotExist(statErr))

	now := time.Now().UTC().Truncate(time.Second)
	k := Key("ghcr.io/a/b:v1", "ccr.ccs.tencentyun.com/x/b:v1", nil, nil, "follow")
	c.Set(k, Entry{
		SourceDigest: "sha256:1111",
		DestDigest:   "sha256:2222",
		MediaType:    "application/vnd.oci.image.index.v1+json",
		SyncedAt:     now,
	})
	require.NoError(t, c.Save(path))

	// No temp file left behind.
	_, tmpErr := os.Stat(path + ".tmp")
	assert.True(t, os.IsNotExist(tmpErr))

	reloaded, err := Load(path)
	require.NoError(t, err)
	assert.Equal(t, 1, reloaded.Len())
	entry, ok := reloaded.Get(k)
	require.True(t, ok)
	assert.Equal(t, "sha256:1111", entry.SourceDigest)
	assert.Equal(t, "sha256:2222", entry.DestDigest)
	assert.True(t, entry.SyncedAt.Equal(now))
}

func TestParseMode(t *testing.T) {
	m, err := ParseMode("")
	require.NoError(t, err)
	assert.Equal(t, ModeDigest, m)

	m, err = ParseMode("ttl")
	require.NoError(t, err)
	assert.Equal(t, ModeTTL, m)

	_, err = ParseMode("unknown")
	require.Error(t, err)
}
