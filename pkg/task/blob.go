package task

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/AliyunContainerService/image-syncer/pkg/sync"
	"github.com/docker/go-units"
	"github.com/opencontainers/go-digest"
	"go.podman.io/image/v5/types"
)

// BlobTask syncs a blob which belongs to the primary ManifestTask.
type BlobTask struct {
	primary Task

	info     types.BlobInfo
	isConfig bool

	dedup    *sync.BlobDeduplicator
	sem      chan struct{}
	transfer TransferOptions
}

func NewBlobTask(manifestTask Task, info types.BlobInfo, isConfig bool, dedup *sync.BlobDeduplicator, sem chan struct{}, transfer TransferOptions) *BlobTask {
	return &BlobTask{
		primary:  manifestTask,
		info:     info,
		isConfig: isConfig,
		dedup:    dedup,
		sem:      sem,
		transfer: transfer,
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
	shortDig := shortDigest(b.info.Digest.String())

	SetStage(ctx, "dedup-wait")
	skipped, err := b.dedup.Do(dedupKey, func() (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}

		SetStage(ctx, "check-blob")
		checkCtx, checkCancel := withOptionalTimeout(ctx, b.transfer.MetaTimeout)
		blobExist, err := dst.CheckBlobExistWithContext(checkCtx, b.info)
		checkCancel()
		if err != nil {
			return false, fmt.Errorf("failed to check blob %s(%v) exist: %w", b.info.Digest, b.info.Size, err)
		}
		if blobExist {
			return true, nil
		}

		if b.sem != nil {
			SetStage(ctx, "wait-blob-sem")
			semWaitStart := time.Now()
			select {
			case b.sem <- struct{}{}:
				defer func() { <-b.sem }()
				if waited := time.Since(semWaitStart); waited >= time.Second && b.transfer.Logger != nil {
					b.transfer.Logger.Debugf("Blob %s waited %s for blob-proc slot", shortDig, waited.Round(time.Millisecond))
				}
			case <-ctx.Done():
				return false, ctx.Err()
			}
		}

		if b.transfer.BufferPool != nil {
			if err := b.syncBuffered(ctx, src, dst, shortDig); err != nil {
				return false, err
			}
			return false, nil
		}

		if err := b.syncDirect(ctx, src, dst, shortDig); err != nil {
			return false, err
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

// syncBuffered decouples source download from destination upload via bounded memory/disk buffering.
func (b *BlobTask) syncBuffered(ctx context.Context, src *sync.ImageSource, dst *sync.ImageDestination, shortDig string) error {
	SetStage(ctx, "download-blob")
	dlStart := time.Now()

	dlCtx, dlCancel := withOptionalTimeout(ctx, b.transfer.BlobTimeout)
	defer dlCancel()

	var bufBlob *sync.BufferedBlob
	var err error
	pullMode := "stream"

	// Try multi-threaded HTTP/1.1 Range pull first when enabled.
	if b.transfer.PullThreads > 1 {
		var finalizeFn func() *sync.BufferedBlob
		var verifyFn func() (digest.Digest, error)

		_, chunkErr := src.PullBlobChunked(
			dlCtx,
			b.info,
			sync.ChunkedPullOptions{
				Threads:          b.transfer.PullThreads,
				ChunkSize:        b.transfer.PullChunkSize,
				ProgressInterval: b.transfer.ProgressInterval,
				StallTimeout:     b.transfer.StallTimeout,
				Logger:           b.transfer.Logger,
			},
			func(totalSize int64) (io.WriterAt, func() error, func(), error) {
				waitStart := time.Now()
				target, fin, abort, ver, acqErr := b.transfer.BufferPool.AcquireTarget(dlCtx, totalSize)
				if acqErr != nil {
					return nil, nil, nil, acqErr
				}
				if waited := time.Since(waitStart); waited >= time.Second && b.transfer.Logger != nil {
					b.transfer.Logger.Infof("Blob %s(%s) waited %s for buffer backpressure",
						shortDig, units.HumanSize(float64(totalSize)), waited.Round(time.Millisecond))
				}
				dlStart = time.Now()
				finalizeFn = fin
				verifyFn = ver
				return target, abort, nil, nil
			},
			func() (digest.Digest, error) {
				if verifyFn == nil {
					return "", nil
				}
				return verifyFn()
			},
		)
		if chunkErr == nil && finalizeFn != nil {
			bufBlob = finalizeFn()
			pullMode = fmt.Sprintf("chunked:%d", b.transfer.PullThreads)
		} else if chunkErr != nil {
			if errors.Is(chunkErr, context.Canceled) || errors.Is(chunkErr, context.DeadlineExceeded) {
				return fmt.Errorf("failed to download blob %s(%v): %w", b.info.Digest, b.info.Size, chunkErr)
			}
			if b.transfer.Logger != nil && !errors.Is(chunkErr, sync.ErrRangeNotSupported) {
				b.transfer.Logger.Warnf("Chunked pull for blob %s failed (%v), falling back to single-stream pull", shortDig, chunkErr)
			}
		}
	}

	if bufBlob == nil {
		var dlProgress *sync.ProgressReader
		var srcCloser io.Closer

		bufBlob, err = b.transfer.BufferPool.AcquireAndFill(
			dlCtx,
			b.info.Size,
			func() (io.ReadCloser, int64, error) {
				if waited := time.Since(dlStart); waited >= time.Second && b.transfer.Logger != nil {
					b.transfer.Logger.Infof("Blob %s(%s) waited %s for buffer backpressure",
						shortDig, units.HumanSize(float64(b.info.Size)), waited.Round(time.Millisecond))
				}
				dlStart = time.Now()
				rc, sz, err := src.GetABlobWithContext(dlCtx, b.info)
				if err == nil {
					srcCloser = rc
				}
				return rc, sz, err
			},
			func(r io.Reader, totalHint int64) (io.Reader, func()) {
				dlProgress = sync.NewProgressReader(dlCtx, r, sync.ProgressConfig{
					Stage:            "download",
					Label:            shortDig,
					Total:            totalHint,
					ProgressInterval: b.transfer.ProgressInterval,
					StallTimeout:     b.transfer.StallTimeout,
					Logger:           b.transfer.Logger,
					OnStall: func(_ *sync.StallError) {
						dlCancel()
						if srcCloser != nil {
							_ = srcCloser.Close()
						}
					},
				})
				return dlProgress, dlProgress.Stop
			},
		)
		if err != nil {
			if dlProgress != nil {
				if sErr := dlProgress.StallErr(); sErr != nil {
					return fmt.Errorf("failed to download blob %s(%v): %w", b.info.Digest, b.info.Size, sErr)
				}
			}
			return fmt.Errorf("failed to download blob %s(%v): %w", b.info.Digest, b.info.Size, err)
		}
	}
	defer bufBlob.Close()

	dlCost := time.Since(dlStart)
	if b.transfer.Logger != nil {
		b.transfer.Logger.Infof("Downloaded blob %s (%s, buffer=%s, mode=%s) in %s (%s)",
			shortDig, units.HumanSize(float64(bufBlob.Size())), bufBlob.Medium(), pullMode,
			dlCost.Round(time.Millisecond), sync.FormatSpeed(bufBlob.Size(), dlCost))
	}

	info := b.info
	info.Size = bufBlob.Size()

	maxAttempts := b.transfer.UploadRetries + 1
	if maxAttempts < 1 {
		maxAttempts = 1
	}

	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}

		SetStage(ctx, fmt.Sprintf("upload-blob(%d/%d)", attempt, maxAttempts))
		upStart := time.Now()

		rc, err := bufBlob.Open()
		if err != nil {
			return fmt.Errorf("failed to reopen buffered blob %s: %w", b.info.Digest, err)
		}

		upCtx, upCancel := withOptionalTimeout(ctx, b.transfer.BlobTimeout)
		upProgress := sync.NewProgressReader(upCtx, rc, sync.ProgressConfig{
			Stage:            fmt.Sprintf("upload#%d", attempt),
			Label:            shortDig,
			Total:            info.Size,
			ProgressInterval: b.transfer.ProgressInterval,
			StallTimeout:     b.transfer.StallTimeout,
			Logger:           b.transfer.Logger,
			OnStall: func(_ *sync.StallError) {
				upCancel()
			},
		})

		wrapped := &progressReadCloser{pr: upProgress, closer: rc}
		err = dst.PutABlobWithContext(upCtx, wrapped, info, b.isConfig)
		upProgress.Stop()
		upCancel()

		if err == nil {
			upCost := time.Since(upStart)
			if b.transfer.Logger != nil {
				b.transfer.Logger.Infof("Uploaded blob %s (%s, buffer=%s, attempt=%d/%d) in %s (%s)",
					shortDig, units.HumanSize(float64(info.Size)), bufBlob.Medium(),
					attempt, maxAttempts, upCost.Round(time.Millisecond), sync.FormatSpeed(info.Size, upCost))
			}
			return nil
		}

		if sErr := upProgress.StallErr(); sErr != nil {
			lastErr = sErr
		} else {
			lastErr = err
		}

		if attempt >= maxAttempts || !isLocalUploadRetryable(lastErr) || ctx.Err() != nil {
			break
		}

		backoff := time.Second << (attempt - 1)
		if backoff > 10*time.Second {
			backoff = 10 * time.Second
		}
		backoff += time.Duration(rand.Int64N(int64(500 * time.Millisecond)))

		if b.transfer.Logger != nil {
			b.transfer.Logger.Warnf("Upload blob %s attempt %d/%d failed after %s (%v); retrying from %s buffer in %s",
				shortDig, attempt, maxAttempts, time.Since(upStart).Round(time.Millisecond),
				lastErr, bufBlob.Medium(), backoff.Round(time.Millisecond))
		}

		SetStage(ctx, fmt.Sprintf("upload-backoff(%d/%d)", attempt, maxAttempts))
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}

	return fmt.Errorf("failed to put blob %s(%v): %w", info.Digest, info.Size, lastErr)
}

// syncDirect streams directly from source to destination when buffering is disabled.
func (b *BlobTask) syncDirect(ctx context.Context, src *sync.ImageSource, dst *sync.ImageDestination, shortDig string) error {
	SetStage(ctx, "stream-blob")
	tCtx, cancel := withOptionalTimeout(ctx, b.transfer.BlobTimeout)
	defer cancel()

	start := time.Now()
	blob, size, err := src.GetABlobWithContext(tCtx, b.info)
	if err != nil {
		return fmt.Errorf("failed to get blob %s(%v): %w", b.info.Digest, size, err)
	}

	info := b.info
	if size > 0 {
		info.Size = size
	}

	pr := sync.NewProgressReader(tCtx, blob, sync.ProgressConfig{
		Stage:            "stream",
		Label:            shortDig,
		Total:            info.Size,
		ProgressInterval: b.transfer.ProgressInterval,
		StallTimeout:     b.transfer.StallTimeout,
		Logger:           b.transfer.Logger,
		OnStall: func(_ *sync.StallError) {
			cancel()
			_ = blob.Close()
		},
	})
	defer pr.Stop()

	err = dst.PutABlobWithContext(tCtx, &progressReadCloser{pr: pr, closer: blob}, info, b.isConfig)
	if err != nil {
		if sErr := pr.StallErr(); sErr != nil {
			return fmt.Errorf("failed to put blob %s(%v): %w", info.Digest, info.Size, sErr)
		}
		return fmt.Errorf("failed to put blob %s(%v): %w", info.Digest, info.Size, err)
	}

	cost := time.Since(start)
	if b.transfer.Logger != nil {
		b.transfer.Logger.Infof("Streamed blob %s (%s) in %s (%s)",
			shortDig, units.HumanSize(float64(pr.Transferred())), cost.Round(time.Millisecond),
			sync.FormatSpeed(pr.Transferred(), cost))
	}
	return nil
}

type progressReadCloser struct {
	pr     *sync.ProgressReader
	closer io.Closer
}

func (p *progressReadCloser) Read(buf []byte) (int, error) {
	return p.pr.Read(buf)
}

func (p *progressReadCloser) Close() error {
	p.pr.Stop()
	if p.closer != nil {
		return p.closer.Close()
	}
	return nil
}

func isLocalUploadRetryable(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return false
	}
	msg := strings.ToLower(err.Error())
	for _, pat := range []string{"unauthorized", "authentication required", "access denied", "forbidden"} {
		if strings.Contains(msg, pat) {
			return false
		}
	}
	return true
}

func shortDigest(d string) string {
	if idx := strings.Index(d, ":"); idx >= 0 && len(d) > idx+13 {
		return d[:idx+13]
	}
	return d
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
