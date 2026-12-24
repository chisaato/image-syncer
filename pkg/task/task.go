package task

import (
	"context"
	"time"

	"github.com/AliyunContainerService/image-syncer/pkg/sync"
	"github.com/sirupsen/logrus"
)

type Type string

const (
	URLType      = Type("URL")
	ManifestType = Type("Manifest")
	RuleType     = Type("Rule")
	BlobType     = Type("Blob")
)

// StageReporter receives live sub-stage updates from running tasks for heartbeat diagnostics.
type StageReporter interface {
	SetStage(stage string)
}

type stageReporterKey struct{}

// WithStageReporter attaches a StageReporter to ctx.
func WithStageReporter(ctx context.Context, reporter StageReporter) context.Context {
	if reporter == nil {
		return ctx
	}
	return context.WithValue(ctx, stageReporterKey{}, reporter)
}

// SetStage updates the active sub-stage on the StageReporter attached to ctx, if any.
func SetStage(ctx context.Context, stage string) {
	if ctx == nil {
		return
	}
	if r, ok := ctx.Value(stageReporterKey{}).(StageReporter); ok && r != nil {
		r.SetStage(stage)
	}
}

// TransferOptions configures blob buffering, progress logging, timeouts, chunked pull, mirrors, and upload retries.
type TransferOptions struct {
	BufferPool        *sync.BlobBufferPool
	Logger            *logrus.Logger
	ProgressInterval  time.Duration
	StallTimeout      time.Duration
	BlobTimeout       time.Duration
	MetaTimeout       time.Duration
	UploadRetries     int
	PullThreads       int
	PullChunkSize     int64
	RegistriesConf    string
	RegistriesConfDir string
}

func withOptionalTimeout(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	if d > 0 {
		return context.WithTimeout(ctx, d)
	}
	return context.WithCancel(ctx)
}

type Task interface {
	// Run executes the task and returns newly unlocked downstream tasks, a status message, and an error if any.
	Run(ctx context.Context) ([]Task, string, error)

	// GetPrimary returns primary task, manifest for a blob, or parent manifest list for a manifest.
	GetPrimary() Task

	// Runnable returns if the task can be executed immediately.
	Runnable() bool

	// ReleaseOnce tries to release one dependency and returns true if the primary task is now runnable.
	ReleaseOnce() bool

	// GetSource returns the source image handle associated with this task, if any.
	GetSource() *sync.ImageSource

	// GetDestination returns the destination image handle associated with this task, if any.
	GetDestination() *sync.ImageDestination

	String() string

	Type() Type
}
