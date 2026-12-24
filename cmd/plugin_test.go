package cmd

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/spf13/cobra"
)

func resetCmdVarsForTest() {
	logPath, logLevel, configFile, authFile, imagesFile = "", "info", "", "", ""
	cacheFile, cacheMode = "", "digest"
	memBufferLimitStr, memBlobMaxStr, diskBufferLimitStr, tempDir = "0", "0", "0", ""
	pullChunkSizeStr, registriesConf, registriesConfDir = "8MiB", "", ""
	procNum, blobProcNum, pullThreads, retries, uploadRetries = 5, 2, 1, 2, 3
	cacheTTL = 0
	disableExpandEnv = false
	dryRun = false
}

func newTestCmd() *cobra.Command {
	c := &cobra.Command{Use: "test"}
	c.Flags().StringVar(&configFile, "config", "", "")
	c.Flags().StringVar(&authFile, "auth", "", "")
	c.Flags().StringVar(&imagesFile, "images", "", "")
	c.Flags().StringVar(&logLevel, "log-level", "info", "")
	c.Flags().StringVar(&cacheFile, "cache-file", "", "")
	c.Flags().StringVar(&cacheMode, "cache-mode", "digest", "")
	c.Flags().DurationVar(&cacheTTL, "cache-ttl", 0, "")
	c.Flags().StringVar(&memBufferLimitStr, "mem-buffer-limit", "0", "")
	c.Flags().StringVar(&memBlobMaxStr, "mem-blob-max", "0", "")
	c.Flags().StringVar(&diskBufferLimitStr, "disk-buffer-limit", "0", "")
	c.Flags().StringVar(&pullChunkSizeStr, "pull-chunk-size", "8MiB", "")
	c.Flags().StringVar(&tempDir, "temp-dir", "", "")
	c.Flags().StringVar(&registriesConf, "registries-conf", "", "")
	c.Flags().StringVar(&registriesConfDir, "registries-conf-dir", "", "")
	c.Flags().IntVar(&procNum, "proc", 5, "")
	c.Flags().IntVar(&blobProcNum, "blob-proc", 2, "")
	c.Flags().IntVar(&pullThreads, "pull-threads", 1, "")
	c.Flags().IntVar(&retries, "retries", 2, "")
	c.Flags().IntVar(&uploadRetries, "upload-retries", 3, "")
	c.Flags().DurationVar(&progressInterval, "progress-interval", 15*time.Second, "")
	c.Flags().DurationVar(&heartbeatInterval, "heartbeat-interval", 30*time.Second, "")
	c.Flags().DurationVar(&stallTimeout, "stall-timeout", 90*time.Second, "")
	c.Flags().DurationVar(&blobTimeout, "blob-timeout", 0, "")
	c.Flags().DurationVar(&metaTimeout, "meta-timeout", 60*time.Second, "")
	c.Flags().BoolVar(&disableExpandEnv, "disable-expand-env", false, "")
	c.Flags().BoolVar(&dryRun, "dry-run", false, "")
	return c
}

func TestApplyPluginEnvBatchJSONAndCache(t *testing.T) {
	resetCmdVarsForTest()
	cacheDir := t.TempDir()
	t.Setenv("PLUGIN_IMAGES", `{"ghcr.io/a/b:1":"ccr.ccs.tencentyun.com/ns/b:1","ghcr.io/a/c:2":"ccr.ccs.tencentyun.com/ns/c:2"}`)
	t.Setenv("PLUGIN_TKE_USERNAME", "100001")
	t.Setenv("PLUGIN_TKE_PASSWORD", "p@ss$word")
	t.Setenv("PLUGIN_CACHE_NAME", "p37/batch")
	t.Setenv("SYNCER_CACHE_DIR", cacheDir)
	t.Setenv("SYNCER_PULL_THREADS", "6")
	t.Setenv("SYNCER_DISK_LIMIT", "2GiB")

	c := newTestCmd()
	cleanup, err := applyPluginEnv(c)
	if err != nil {
		t.Fatalf("applyPluginEnv failed: %v", err)
	}
	defer cleanup()

	if pullThreads != 6 || diskBufferLimitStr != "2GiB" {
		t.Fatalf("unexpected tuning env: pullThreads=%d disk=%s", pullThreads, diskBufferLimitStr)
	}
	if !disableExpandEnv {
		t.Fatalf("expected disableExpandEnv=true when auth generated from plugin env")
	}
	wantCache := filepath.Join(cacheDir, "p37_batch.json")
	if cacheFile != wantCache || cacheMode != "digest" || cacheTTL != 168*time.Hour {
		t.Fatalf("unexpected cache config: file=%s mode=%s ttl=%v", cacheFile, cacheMode, cacheTTL)
	}

	imgRaw, err := os.ReadFile(imagesFile)
	if err != nil {
		t.Fatalf("read generated imagesFile: %v", err)
	}
	var gotImgs map[string]string
	if err := json.Unmarshal(imgRaw, &gotImgs); err != nil {
		t.Fatalf("unmarshal imagesFile: %v", err)
	}
	if len(gotImgs) != 2 || gotImgs["ghcr.io/a/b:1"] != "ccr.ccs.tencentyun.com/ns/b:1" {
		t.Fatalf("unexpected images map: %#v", gotImgs)
	}

	authRaw, err := os.ReadFile(authFile)
	if err != nil {
		t.Fatalf("read generated authFile: %v", err)
	}
	var gotAuth map[string]pluginAuthEntry
	if err := json.Unmarshal(authRaw, &gotAuth); err != nil {
		t.Fatalf("unmarshal authFile: %v", err)
	}
	if gotAuth["ccr.ccs.tencentyun.com"].Password != "p@ss$word" {
		t.Fatalf("unexpected auth map: %#v", gotAuth)
	}
}

func TestApplyPluginEnvSingleSrcDstAndFlagPrecedence(t *testing.T) {
	resetCmdVarsForTest()
	t.Setenv("PLUGIN_SRC", "ghcr.io/x/y:latest")
	t.Setenv("PLUGIN_DST", "ccr.ccs.tencentyun.com/ns/y:latest")
	t.Setenv("SYNCER_PULL_THREADS", "8")

	c := newTestCmd()
	if err := c.Flags().Set("pull-threads", "3"); err != nil {
		t.Fatalf("set flag: %v", err)
	}
	cleanup, err := applyPluginEnv(c)
	if err != nil {
		t.Fatalf("applyPluginEnv failed: %v", err)
	}
	defer cleanup()

	if pullThreads != 3 {
		t.Fatalf("expected explicit flag pull-threads=3 to override env, got %d", pullThreads)
	}
	imgRaw, err := os.ReadFile(imagesFile)
	if err != nil {
		t.Fatalf("read generated imagesFile: %v", err)
	}
	var gotImgs map[string]string
	if err := json.Unmarshal(imgRaw, &gotImgs); err != nil {
		t.Fatalf("unmarshal imagesFile: %v", err)
	}
	if gotImgs["ghcr.io/x/y:latest"] != "ccr.ccs.tencentyun.com/ns/y:latest" {
		t.Fatalf("unexpected single image map: %#v", gotImgs)
	}
}
