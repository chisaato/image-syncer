package cmd

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/AliyunContainerService/image-syncer/pkg/client"
	"github.com/AliyunContainerService/image-syncer/pkg/utils"
	"github.com/docker/go-units"
	"github.com/spf13/cobra"
)

// Version is set at build time via -ldflags "-X github.com/AliyunContainerService/image-syncer/cmd.Version=...".
var Version = "dev"

var (
	logPath, logLevel, configFile, authFile, imagesFile, successImagesFile, outputImagesFormat string
	attestationMode, cacheFile, cacheMode                                                      string
	memBufferLimitStr, memBlobMaxStr, diskBufferLimitStr, tempDir                              string
	pullChunkSizeStr, registriesConf, registriesConfDir                                        string

	procNum, blobProcNum, pullThreads, retries, uploadRetries                     int
	cacheTTL, progressInterval, heartbeatInterval, stallTimeout, blobTimeout      time.Duration
	metaTimeout                                                                   time.Duration

	osFilterList, archFilterList []string

	forceUpdate, disableExpandEnv, dryRun bool
)

func parseByteSize(flagName, raw string) (int64, error) {
	s := strings.TrimSpace(raw)
	if s == "" || s == "0" {
		return 0, nil
	}
	n, err := units.RAMInBytes(s)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("invalid %s %q: %w", flagName, raw, err)
	}
	return n, nil
}

// RootCmd describes "image-syncer" command.
var RootCmd = &cobra.Command{
	Use:     "image-syncer",
	Aliases: []string{"image-syncer"},
	Version: Version,
	Short:   "A docker registry image synchronization tool",
	Long: `A Fast and Flexible docker registry image synchronization tool implemented in Go.

	Complete documentation is available at https://github.com/AliyunContainerService/image-syncer`,
	RunE: func(cmd *cobra.Command, args []string) error {
		cmd.SilenceErrors = true

		cleanupPlugin, err := applyPluginEnv(cmd)
		if err != nil {
			return err
		}
		defer cleanupPlugin()

		memLimit, err := parseByteSize("--mem-buffer-limit", memBufferLimitStr)
		if err != nil {
			return err
		}
		memBlobMax, err := parseByteSize("--mem-blob-max", memBlobMaxStr)
		if err != nil {
			return err
		}
		diskLimit, err := parseByteSize("--disk-buffer-limit", diskBufferLimitStr)
		if err != nil {
			return err
		}
		pullChunkSize, err := parseByteSize("--pull-chunk-size", pullChunkSizeStr)
		if err != nil {
			return err
		}

		syncClient, err := client.NewSyncClient(client.Options{
			ConfigFile:         configFile,
			AuthFile:           authFile,
			ImagesFile:         imagesFile,
			LogFile:            logPath,
			LogLevel:           logLevel,
			SuccessImagesFile:  successImagesFile,
			OutputImagesFormat: outputImagesFormat,
			ProcNum:            procNum,
			BlobProcNum:        blobProcNum,
			Retries:            retries,
			UploadRetries:      uploadRetries,
			OSFilterList:       utils.RemoveEmptyItems(osFilterList),
			ArchFilterList:     utils.RemoveEmptyItems(archFilterList),
			AttestationMode:    attestationMode,
			CacheFile:          cacheFile,
			CacheMode:          cacheMode,
			CacheTTL:           cacheTTL,
			ProgressInterval:   progressInterval,
			HeartbeatInterval:  heartbeatInterval,
			StallTimeout:       stallTimeout,
			BlobTimeout:        blobTimeout,
			MetaTimeout:        metaTimeout,
			MemBufferLimit:     memLimit,
			MemBlobMax:         memBlobMax,
			DiskBufferLimit:    diskLimit,
			TempDir:            tempDir,
			PullThreads:        pullThreads,
			PullChunkSize:      pullChunkSize,
			RegistriesConf:     registriesConf,
			RegistriesConfDir:  registriesConfDir,
			ForceUpdate:        forceUpdate,
			DisableExpandEnv:   disableExpandEnv,
			DryRun:             dryRun,
		})
		if err != nil {
			return fmt.Errorf("init sync client error: %v", err)
		}

		cmd.SilenceUsage = true
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()

		return syncClient.Run(ctx)
	},
}

func init() {
	RootCmd.PersistentFlags().StringVar(&configFile, "config", "", "config file path. This flag is deprecated and will be removed in the future. Please use --auth and --images instead.")
	RootCmd.PersistentFlags().StringVar(&authFile, "auth", "", "auth file path. This flag need to be pair used with --images.")
	RootCmd.PersistentFlags().StringVar(&imagesFile, "images", "", "images file path. This flag need to be pair used with --auth")
	RootCmd.PersistentFlags().StringVar(&logPath, "log", "", "log file path (default in os.Stderr)")
	RootCmd.PersistentFlags().StringVar(&logLevel, "log-level", "info", "log level: trace, debug, info, warn, error")
	RootCmd.PersistentFlags().IntVarP(&procNum, "proc", "p", 5, "numbers of working goroutines")
	RootCmd.PersistentFlags().IntVar(&blobProcNum, "blob-proc", 0, "max concurrent blob transfers (0 means unlimited within --proc)")
	RootCmd.PersistentFlags().IntVarP(&retries, "retries", "r", 2, "times to retry failed task")
	RootCmd.PersistentFlags().IntVar(&uploadRetries, "upload-retries", 2, "times to retry uploading a buffered blob before re-queuing the task")
	RootCmd.PersistentFlags().StringArrayVar(&osFilterList, "os", []string{}, "os list to filter source tags")
	RootCmd.PersistentFlags().StringArrayVar(&archFilterList, "arch", []string{}, "architecture list to filter source tags")
	RootCmd.PersistentFlags().StringVar(&attestationMode, "attestation", "follow", "OCI attestation manifest handling: follow, keep, or drop")
	RootCmd.PersistentFlags().StringVar(&cacheFile, "cache-file", "", "persistent incremental sync cache JSON file path")
	RootCmd.PersistentFlags().StringVar(&cacheMode, "cache-mode", "digest", "sync cache validation mode: digest (HEAD check) or ttl (skip within TTL)")
	RootCmd.PersistentFlags().DurationVar(&cacheTTL, "cache-ttl", 168*time.Hour, "cache entry freshness TTL (0 disables TTL expiry in digest mode)")
	RootCmd.PersistentFlags().DurationVar(&progressInterval, "progress-interval", 15*time.Second, "blob transfer progress log interval (0 disables)")
	RootCmd.PersistentFlags().DurationVar(&heartbeatInterval, "heartbeat-interval", 30*time.Second, "in-flight task heartbeat log interval (0 disables)")
	RootCmd.PersistentFlags().DurationVar(&stallTimeout, "stall-timeout", 90*time.Second, "abort a blob download/upload if no bytes progress within this duration (0 disables)")
	RootCmd.PersistentFlags().DurationVar(&blobTimeout, "blob-timeout", 30*time.Minute, "hard timeout per blob download or upload attempt (0 disables)")
	RootCmd.PersistentFlags().DurationVar(&metaTimeout, "meta-timeout", 60*time.Second, "timeout for metadata operations such as manifest/blob HEAD and push (0 disables)")
	RootCmd.PersistentFlags().StringVar(&memBufferLimitStr, "mem-buffer-limit", "1GiB", "total memory budget for buffering blobs before upload (0 disables memory buffer)")
	RootCmd.PersistentFlags().StringVar(&memBlobMaxStr, "mem-blob-max", "64MiB", "max single blob size eligible for memory buffer")
	RootCmd.PersistentFlags().StringVar(&diskBufferLimitStr, "disk-buffer-limit", "8GiB", "total disk budget for temporary blob files (0 disables disk buffer)")
	RootCmd.PersistentFlags().StringVar(&tempDir, "temp-dir", "", "directory for temporary blob buffer files (default: OS temp dir)")
	RootCmd.PersistentFlags().IntVar(&pullThreads, "pull-threads", 1, "concurrent HTTP/1.1 Range connections per blob download (1 disables chunked pull)")
	RootCmd.PersistentFlags().StringVar(&pullChunkSizeStr, "pull-chunk-size", "8MiB", "chunk size for multi-threaded blob Range pulls")
	RootCmd.PersistentFlags().StringVar(&registriesConf, "registries-conf", "", "path to a Podman-compatible registries.conf file for source mirror routing")
	RootCmd.PersistentFlags().StringVar(&registriesConfDir, "registries-conf-dir", "", "path to a Podman-compatible registries.conf.d directory for source mirror routing")
	RootCmd.PersistentFlags().BoolVar(&forceUpdate, "force", false, "force update manifest whether the destination manifest exists")
	RootCmd.PersistentFlags().BoolVar(&dryRun, "dry-run", false, "preview planned prune and sync actions without modifying any registry")
	RootCmd.PersistentFlags().BoolVar(&disableExpandEnv, "disable-expand-env", false, "disable environment variable expansion in auth username/password")
	RootCmd.PersistentFlags().StringVar(&successImagesFile, "output-success-images", "", "output success images in a new file")
	RootCmd.PersistentFlags().StringVar(&outputImagesFormat, "output-images-format", "yaml", "success images output format, json or yaml")
}

// Execute executes the RootCmd.
func Execute() {
	RootCmd.Version = Version
	if err := RootCmd.Execute(); err != nil {
		fmt.Println(err)
		os.Exit(-1)
	}
}
