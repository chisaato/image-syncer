package cmd

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/AliyunContainerService/image-syncer/pkg/client"
	"github.com/AliyunContainerService/image-syncer/pkg/utils"
	"github.com/spf13/cobra"
)

// Version is set at build time via -ldflags "-X github.com/AliyunContainerService/image-syncer/cmd.Version=...".
var Version = "dev"

var (
	logPath, configFile, authFile, imagesFile, successImagesFile, outputImagesFormat string
	attestationMode, cacheFile, cacheMode                                            string

	procNum, blobProcNum, retries int
	cacheTTL                      time.Duration

	osFilterList, archFilterList []string

	forceUpdate, disableExpandEnv bool
)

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

		syncClient, err := client.NewSyncClient(client.Options{
			ConfigFile:         configFile,
			AuthFile:           authFile,
			ImagesFile:         imagesFile,
			LogFile:            logPath,
			SuccessImagesFile:  successImagesFile,
			OutputImagesFormat: outputImagesFormat,
			ProcNum:            procNum,
			BlobProcNum:        blobProcNum,
			Retries:            retries,
			OSFilterList:       utils.RemoveEmptyItems(osFilterList),
			ArchFilterList:     utils.RemoveEmptyItems(archFilterList),
			AttestationMode:    attestationMode,
			CacheFile:          cacheFile,
			CacheMode:          cacheMode,
			CacheTTL:           cacheTTL,
			ForceUpdate:        forceUpdate,
			DisableExpandEnv:   disableExpandEnv,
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
	RootCmd.PersistentFlags().IntVarP(&procNum, "proc", "p", 5, "numbers of working goroutines")
	RootCmd.PersistentFlags().IntVar(&blobProcNum, "blob-proc", 0, "max concurrent blob transfers (0 means unlimited within --proc)")
	RootCmd.PersistentFlags().IntVarP(&retries, "retries", "r", 2, "times to retry failed task")
	RootCmd.PersistentFlags().StringArrayVar(&osFilterList, "os", []string{}, "os list to filter source tags")
	RootCmd.PersistentFlags().StringArrayVar(&archFilterList, "arch", []string{}, "architecture list to filter source tags")
	RootCmd.PersistentFlags().StringVar(&attestationMode, "attestation", "follow", "OCI attestation manifest handling: follow, keep, or drop")
	RootCmd.PersistentFlags().StringVar(&cacheFile, "cache-file", "", "persistent incremental sync cache JSON file path")
	RootCmd.PersistentFlags().StringVar(&cacheMode, "cache-mode", "digest", "sync cache validation mode: digest (HEAD check) or ttl (skip within TTL)")
	RootCmd.PersistentFlags().DurationVar(&cacheTTL, "cache-ttl", 168*time.Hour, "cache entry freshness TTL (0 disables TTL expiry in digest mode)")
	RootCmd.PersistentFlags().BoolVar(&forceUpdate, "force", false, "force update manifest whether the destination manifest exists")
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
