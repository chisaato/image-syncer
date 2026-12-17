package task

import (
	"context"
	"fmt"

	"github.com/AliyunContainerService/image-syncer/pkg/sync"
	"github.com/docker/go-units"
	"go.podman.io/image/v5/types"
)

// BlobTask syncs a blob which belongs to the primary ManifestTask.
type BlobTask struct {
	primary Task

	info     types.BlobInfo
	isConfig bool

	dedup *sync.BlobDeduplicator
	sem   chan struct{}
}

func NewBlobTask(manifestTask Task, info types.BlobInfo, isConfig bool, dedup *sync.BlobDeduplicator, sem chan struct{}) *BlobTask {
	return &BlobTask{
		primary:  manifestTask,
		info:     info,
		isConfig: isConfig,
		dedup:    dedup,
		sem:      sem,
	}
}

func (b *BlobTask) Run(ctx context.Context) ([]Task, string, error) {
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}

	var resultMsg string

	dst := b.primary.GetDestination()
	src := b.primary.GetSource()

	dedupKey := dst.GetRegistry() + "/" + dst.GetRepository() + "@" + b.info.Digest.String()

	skipped, err := b.dedup.Do(dedupKey, func() (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}

		blobExist, err := dst.CheckBlobExist(b.info)
		if err != nil {
			return false, fmt.Errorf("failed to check blob %s(%v) exist: %w", b.info.Digest, b.info.Size, err)
		}
		if blobExist {
			return true, nil
		}

		if b.sem != nil {
			select {
			case b.sem <- struct{}{}:
				defer func() { <-b.sem }()
			case <-ctx.Done():
				return false, ctx.Err()
			}
		}

		blob, size, err := src.GetABlob(b.info)
		if err != nil {
			return false, fmt.Errorf("failed to get blob %s(%v): %w", b.info.Digest, size, err)
		}

		info := b.info
		info.Size = size
		if err = dst.PutABlob(blob, info, b.isConfig); err != nil {
			return false, fmt.Errorf("failed to put blob %s(%v): %w", info.Digest, info.Size, err)
		}

		return false, nil
	})
	if err != nil {
		return nil, resultMsg, err
	}

	if skipped {
		resultMsg = "ignore exist blob"
	}

	if b.primary.ReleaseOnce() {
		resultMsg = "start to sync manifest"
		return []Task{b.primary}, resultMsg, nil
	}
	return nil, resultMsg, nil
}

func (b *BlobTask) GetPrimary() Task {
	return b.primary
}

func (b *BlobTask) Runnable() bool {
	return true
}

func (b *BlobTask) ReleaseOnce() bool {
	return true
}

func (b *BlobTask) GetSource() *sync.ImageSource {
	return b.primary.GetSource()
}

func (b *BlobTask) GetDestination() *sync.ImageDestination {
	return b.primary.GetDestination()
}

func (b *BlobTask) String() string {
	return fmt.Sprintf("synchronizing blob %s(%v) from %s to %s",
		b.info.Digest, units.HumanSize(float64(b.info.Size)), b.GetSource().String(), b.GetDestination().String())
}

func (b *BlobTask) Type() Type {
	return BlobType
}
