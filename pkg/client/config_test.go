package client

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/AliyunContainerService/image-syncer/pkg/utils/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConfigGetAuth_LongestPrefixMatch(t *testing.T) {
	cfg := &Config{
		AuthList: map[string]types.Auth{
			"ghcr.io": {
				Username: "short",
				Password: "p1",
			},
			"ghcr.io/pterodactyl/yolks": {
				Username: "longest",
				Password: "p3",
			},
			"ghcr.io/pterodactyl": {
				Username: "mid",
				Password: "p2",
			},
		},
	}

	// Run multiple times because map iteration order is randomized.
	for i := 0; i < 30; i++ {
		auth, ok := cfg.GetAuth("ghcr.io/pterodactyl/yolks:java_21")
		require.True(t, ok)
		assert.Equal(t, "longest", auth.Username)

		auth, ok = cfg.GetAuth("ghcr.io/pterodactyl/games")
		require.True(t, ok)
		assert.Equal(t, "mid", auth.Username)

		auth, ok = cfg.GetAuth("ghcr.io/other/repo")
		require.True(t, ok)
		assert.Equal(t, "short", auth.Username)
	}
}

func TestNewSyncConfig_DisableExpandEnv(t *testing.T) {
	t.Setenv("TEST_SYNC_SECRET", "expanded-val")

	dir := t.TempDir()
	authPath := filepath.Join(dir, "auth.json")
	imagesPath := filepath.Join(dir, "images.yml")

	require.NoError(t, os.WriteFile(authPath, []byte(`{
  "ghcr.io": {
    "username": "user",
    "password": "${TEST_SYNC_SECRET}"
  }
}`), 0644))
	require.NoError(t, os.WriteFile(imagesPath, []byte("nginx:latest: example.com/nginx:latest\n"), 0644))

	// Default expands env vars.
	cfg, err := NewSyncConfig("", authPath, imagesPath, nil, nil, false, nil)
	require.NoError(t, err)
	assert.Equal(t, "expanded-val", cfg.AuthList["ghcr.io"].Password)

	// disableExpandEnv=true preserves literal "$".
	cfgNoExpand, err := NewSyncConfig("", authPath, imagesPath, nil, nil, true, nil)
	require.NoError(t, err)
	assert.Equal(t, "${TEST_SYNC_SECRET}", cfgNoExpand.AuthList["ghcr.io"].Password)
}
