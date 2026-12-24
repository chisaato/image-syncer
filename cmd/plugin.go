package cmd

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/AliyunContainerService/image-syncer/pkg/utils/types"
	"github.com/spf13/cobra"
)

type pluginAuthEntry struct {
	Username      string            `json:"username"`
	Password      string            `json:"password"`
	Deleter       string            `json:"deleter,omitempty"`
	DeleterConfig map[string]string `json:"deleter_config,omitempty"`
}

func firstNonEmptyEnv(keys ...string) string {
	for _, k := range keys {
		if v := strings.TrimSpace(os.Getenv(k)); v != "" {
			return v
		}
	}
	return ""
}

func sanitizeCacheName(raw string) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(raw) {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '.' || r == '_' || r == '-':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	res := strings.Trim(b.String(), "._-")
	if res == "" {
		return "default"
	}
	return res
}

func applyEnvString(cmd *cobra.Command, flagName string, target *string, envKeys ...string) {
	if cmd.Flags().Changed(flagName) {
		return
	}
	if v := firstNonEmptyEnv(envKeys...); v != "" {
		*target = v
	}
}

func applyEnvInt(cmd *cobra.Command, flagName string, target *int, envKeys ...string) error {
	if cmd.Flags().Changed(flagName) {
		return nil
	}
	raw := firstNonEmptyEnv(envKeys...)
	if raw == "" {
		return nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		return fmt.Errorf("invalid integer for --%s (%q): %w", flagName, raw, err)
	}
	*target = n
	return nil
}

func applyEnvDuration(cmd *cobra.Command, flagName string, target *time.Duration, envKeys ...string) error {
	if cmd.Flags().Changed(flagName) {
		return nil
	}
	raw := firstNonEmptyEnv(envKeys...)
	if raw == "" {
		return nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return fmt.Errorf("invalid duration for --%s (%q): %w", flagName, raw, err)
	}
	*target = d
	return nil
}

// applyPluginEnv fills unset CLI flags from Woodpecker PLUGIN_* / SYNCER_* environment variables
// and materializes structured images/auth JSON files into a temporary directory.
func applyPluginEnv(cmd *cobra.Command) (func(), error) {
	noop := func() {}

	// 通用调优环境变量：在任意模式（CLI 或 Plugin）下，只要未显式传 flag 均可生效。
	applyEnvString(cmd, "log-level", &logLevel, "PLUGIN_LOG_LEVEL", "SYNCER_LOG_LEVEL")
	applyEnvString(cmd, "mem-buffer-limit", &memBufferLimitStr, "PLUGIN_MEM_BUFFER_LIMIT", "SYNCER_MEM_LIMIT")
	applyEnvString(cmd, "mem-blob-max", &memBlobMaxStr, "PLUGIN_MEM_BLOB_MAX", "SYNCER_MEM_BLOB_MAX")
	applyEnvString(cmd, "disk-buffer-limit", &diskBufferLimitStr, "PLUGIN_DISK_BUFFER_LIMIT", "SYNCER_DISK_LIMIT")
	applyEnvString(cmd, "pull-chunk-size", &pullChunkSizeStr, "PLUGIN_PULL_CHUNK_SIZE", "SYNCER_PULL_CHUNK_SIZE")
	applyEnvString(cmd, "temp-dir", &tempDir, "PLUGIN_TEMP_DIR", "SYNCER_TEMP_DIR")
	applyEnvString(cmd, "registries-conf", &registriesConf, "PLUGIN_REGISTRIES_CONF", "SYNCER_REGISTRIES_CONF")
	applyEnvString(cmd, "registries-conf-dir", &registriesConfDir, "PLUGIN_REGISTRIES_CONF_DIR", "SYNCER_REGISTRIES_CONF_DIR")

	for _, item := range []struct {
		flag   string
		target *int
		envs   []string
	}{
		{"retries", &retries, []string{"PLUGIN_RETRIES", "SYNCER_RETRIES"}},
		{"upload-retries", &uploadRetries, []string{"PLUGIN_UPLOAD_RETRIES", "SYNCER_UPLOAD_RETRIES"}},
		{"proc", &procNum, []string{"PLUGIN_PROC", "SYNCER_PROC"}},
		{"blob-proc", &blobProcNum, []string{"PLUGIN_BLOB_PROC", "SYNCER_BLOB_PROC"}},
		{"pull-threads", &pullThreads, []string{"PLUGIN_PULL_THREADS", "SYNCER_PULL_THREADS"}},
	} {
		if err := applyEnvInt(cmd, item.flag, item.target, item.envs...); err != nil {
			return noop, err
		}
	}

	for _, item := range []struct {
		flag   string
		target *time.Duration
		envs   []string
	}{
		{"cache-ttl", &cacheTTL, []string{"PLUGIN_CACHE_TTL", "SYNCER_CACHE_TTL"}},
		{"progress-interval", &progressInterval, []string{"PLUGIN_PROGRESS_INTERVAL", "SYNCER_PROGRESS_INTERVAL"}},
		{"heartbeat-interval", &heartbeatInterval, []string{"PLUGIN_HEARTBEAT_INTERVAL", "SYNCER_HEARTBEAT_INTERVAL"}},
		{"stall-timeout", &stallTimeout, []string{"PLUGIN_STALL_TIMEOUT", "SYNCER_STALL_TIMEOUT"}},
		{"blob-timeout", &blobTimeout, []string{"PLUGIN_BLOB_TIMEOUT", "SYNCER_BLOB_TIMEOUT"}},
		{"meta-timeout", &metaTimeout, []string{"PLUGIN_META_TIMEOUT", "SYNCER_META_TIMEOUT"}},
	} {
		if err := applyEnvDuration(cmd, item.flag, item.target, item.envs...); err != nil {
			return noop, err
		}
	}

	// 解析 Plugin 镜像映射：支持 PLUGIN_IMAGES (JSON object，兼容 string/array/rule object) 或 PLUGIN_SRC + PLUGIN_DST。
	rawImages := firstNonEmptyEnv("PLUGIN_IMAGES")
	rawSrc := firstNonEmptyEnv("PLUGIN_SRC")
	rawDst := firstNonEmptyEnv("PLUGIN_DST")
	hasPluginImages := rawImages != "" || rawSrc != "" || rawDst != ""

	if !cmd.Flags().Changed("dry-run") {
		if rawDry := strings.ToLower(firstNonEmptyEnv("PLUGIN_DRY_RUN", "SYNCER_DRY_RUN")); rawDry == "true" || rawDry == "1" {
			dryRun = true
		}
	}

	var imageMap map[string]interface{}
	if hasPluginImages && !cmd.Flags().Changed("images") && !cmd.Flags().Changed("config") {
		imageMap = make(map[string]interface{})
		if rawImages != "" {
			if err := json.Unmarshal([]byte(rawImages), &imageMap); err != nil {
				return noop, fmt.Errorf("invalid PLUGIN_IMAGES JSON object: %w", err)
			}
		}
		if rawSrc != "" || rawDst != "" {
			if rawSrc == "" || rawDst == "" {
				return noop, fmt.Errorf("both PLUGIN_SRC and PLUGIN_DST must be set")
			}
			imageMap[rawSrc] = rawDst
		}
		if _, err := types.ParseSyncRules(imageMap); err != nil {
			return noop, fmt.Errorf("invalid PLUGIN_IMAGES rules: %w", err)
		}
	}

	// 解析 Plugin 认证凭据：结构化构造 auth map，不做字符串拼接。
	authMap := make(map[string]pluginAuthEntry)
	if !cmd.Flags().Changed("auth") && !cmd.Flags().Changed("config") {
		if rawAuth := firstNonEmptyEnv("PLUGIN_AUTH_JSON"); rawAuth != "" {
			if err := json.Unmarshal([]byte(rawAuth), &authMap); err != nil {
				return noop, fmt.Errorf("invalid PLUGIN_AUTH_JSON: %w", err)
			}
		}
		for _, reg := range []struct {
			host     string
			userEnvs []string
			passEnvs []string
		}{
			{"ccr.ccs.tencentyun.com", []string{"PLUGIN_TKE_USERNAME"}, []string{"PLUGIN_TKE_PASSWORD"}},
			{"ghcr.io", []string{"PLUGIN_GHCR_USERNAME"}, []string{"PLUGIN_GHCR_PASSWORD"}},
			{"registry.hub.docker.com", []string{"PLUGIN_HUB_USERNAME"}, []string{"PLUGIN_HUB_PASSWORD"}},
		} {
			u := firstNonEmptyEnv(reg.userEnvs...)
			p := firstNonEmptyEnv(reg.passEnvs...)
			if u != "" && p != "" {
				entry := authMap[reg.host]
				entry.Username = u
				entry.Password = p
				authMap[reg.host] = entry
			}
		}
		// 若配置了可插拔删除驱动（例如 PLUGIN_TKE_DELETER 或 PLUGIN_TKE_SECRET_ID/KEY），附加到对应 auth 条目。
		if entry, ok := authMap["ccr.ccs.tencentyun.com"]; ok {
			delDriver := firstNonEmptyEnv("PLUGIN_TKE_DELETER")
			secretID := firstNonEmptyEnv("PLUGIN_TKE_SECRET_ID", "TENCENTCLOUD_SECRET_ID")
			secretKey := firstNonEmptyEnv("PLUGIN_TKE_SECRET_KEY", "TENCENTCLOUD_SECRET_KEY")
			region := firstNonEmptyEnv("PLUGIN_TKE_REGION", "TENCENTCLOUD_REGION")
			if delDriver != "" || (secretID != "" && secretKey != "") {
				if delDriver == "" {
					delDriver = "tencent-tcr-personal"
				}
				entry.Deleter = delDriver
				if entry.DeleterConfig == nil {
					entry.DeleterConfig = make(map[string]string)
				}
				if secretID != "" {
					entry.DeleterConfig["secret_id"] = secretID
				}
				if secretKey != "" {
					entry.DeleterConfig["secret_key"] = secretKey
				}
				if region != "" {
					entry.DeleterConfig["region"] = region
				}
				authMap["ccr.ccs.tencentyun.com"] = entry
			}
		}
	}

	// 自动配置持久化 digest cache（若指定了 CACHE_DIR 且处于 Plugin 模式或显式给了 PLUGIN_CACHE_NAME）。
	if !cmd.Flags().Changed("cache-file") {
		cacheDir := firstNonEmptyEnv("PLUGIN_CACHE_DIR", "SYNCER_CACHE_DIR")
		cacheName := firstNonEmptyEnv("PLUGIN_CACHE_NAME")
		if cacheDir != "" && (cacheName != "" || hasPluginImages) {
			if cacheName == "" {
				cacheName = "default"
			}
			if err := os.MkdirAll(cacheDir, 0o755); err != nil {
				return noop, fmt.Errorf("create cache dir %q: %w", cacheDir, err)
			}
			cacheFile = filepath.Join(cacheDir, sanitizeCacheName(cacheName)+".json")
			if !cmd.Flags().Changed("cache-mode") {
				cacheMode = firstNonEmptyEnv("PLUGIN_CACHE_MODE", "SYNCER_CACHE_MODE")
				if cacheMode == "" {
					cacheMode = "digest"
				}
			}
			if !cmd.Flags().Changed("cache-ttl") && firstNonEmptyEnv("PLUGIN_CACHE_TTL", "SYNCER_CACHE_TTL") == "" {
				cacheTTL = 168 * time.Hour
			}
		}
	}

	if len(imageMap) == 0 && len(authMap) == 0 {
		return noop, nil
	}

	pluginTmpDir, err := os.MkdirTemp("", "image-syncer-plugin-*")
	if err != nil {
		return noop, fmt.Errorf("create plugin temp dir: %w", err)
	}
	cleanup := func() { _ = os.RemoveAll(pluginTmpDir) }

	if len(imageMap) > 0 {
		data, err := json.Marshal(imageMap)
		if err != nil {
			cleanup()
			return noop, fmt.Errorf("marshal plugin images: %w", err)
		}
		p := filepath.Join(pluginTmpDir, "images.json")
		if err := os.WriteFile(p, data, 0o600); err != nil {
			cleanup()
			return noop, fmt.Errorf("write plugin images file: %w", err)
		}
		imagesFile = p
	}

	if len(authMap) > 0 {
		data, err := json.Marshal(authMap)
		if err != nil {
			cleanup()
			return noop, fmt.Errorf("marshal plugin auth: %w", err)
		}
		p := filepath.Join(pluginTmpDir, "auth.json")
		if err := os.WriteFile(p, data, 0o600); err != nil {
			cleanup()
			return noop, fmt.Errorf("write plugin auth file: %w", err)
		}
		authFile = p
		// 凭据已由 Go 结构化序列化写入，避免密码中含 '$' 被二次展开破坏。
		if !cmd.Flags().Changed("disable-expand-env") {
			disableExpandEnv = true
		}
	}

	return cleanup, nil
}
