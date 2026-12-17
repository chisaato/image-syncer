package task

import (
	"context"

	"github.com/AliyunContainerService/image-syncer/pkg/sync"
)

type Type string

const (
	URLType      = Type("URL")
	ManifestType = Type("Manifest")
	RuleType     = Type("Rule")
	BlobType     = Type("Blob")
)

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
