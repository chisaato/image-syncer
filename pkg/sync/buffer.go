package sync

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	gosync "sync"

	"github.com/opencontainers/go-digest"
	"golang.org/x/sync/semaphore"
)

const (
	// DefaultMemBufferLimit is the default total memory budget for buffering blobs.
	DefaultMemBufferLimit int64 = 1 << 30 // 1 GiB
	// DefaultMemBlobMax is the default maximum size of a single blob eligible for memory buffering.
	DefaultMemBlobMax int64 = 64 << 20 // 64 MiB
	// DefaultDiskBufferLimit is the default total disk budget for temporary blob files.
	DefaultDiskBufferLimit int64 = 8 << 30 // 8 GiB
	// unknownBlobWeight is the fallback reservation weight when a blob's size is unknown.
	unknownBlobWeight int64 = 256 << 20 // 256 MiB
)

// BlobBufferOptions configures the two-tier (memory + disk) blob buffer pool and backpressure limits.
type BlobBufferOptions struct {
	MemLimit   int64
	MemBlobMax int64
	DiskLimit  int64
	TempDir    string
}

// BlobBufferPool decouples blob downloads from uploads using bounded memory and disk buffers.
// When buffer budgets are saturated, new downloads block until active uploads release their buffers.
type BlobBufferPool struct {
	memLimit   int64
	memBlobMax int64
	diskLimit  int64
	tempDir    string

	memSem  *semaphore.Weighted
	diskSem *semaphore.Weighted
}

// NewBlobBufferPool creates a BlobBufferPool. Returns nil if both memory and disk limits are <= 0
// (which disables buffering and falls back to direct streaming).
func NewBlobBufferPool(opts BlobBufferOptions) *BlobBufferPool {
	if opts.MemLimit <= 0 && opts.DiskLimit <= 0 {
		return nil
	}

	memBlobMax := opts.MemBlobMax
	if memBlobMax <= 0 && opts.MemLimit > 0 {
		memBlobMax = DefaultMemBlobMax
	}
	if opts.MemLimit > 0 && memBlobMax > opts.MemLimit {
		memBlobMax = opts.MemLimit
	}

	p := &BlobBufferPool{
		memLimit:   opts.MemLimit,
		memBlobMax: memBlobMax,
		diskLimit:  opts.DiskLimit,
		tempDir:    opts.TempDir,
	}
	if opts.MemLimit > 0 {
		p.memSem = semaphore.NewWeighted(opts.MemLimit)
	}
	if opts.DiskLimit > 0 {
		p.diskSem = semaphore.NewWeighted(opts.DiskLimit)
	}
	return p
}

// BufferedBlob holds a fully downloaded blob in memory or a temporary file on disk.
// Open() may be called multiple times to retry uploads without re-downloading from the source registry.
type BufferedBlob struct {
	medium string // "mem" or "disk"
	size   int64

	data []byte

	file     *os.File
	filePath string

	releaseOnce gosync.Once
	releaseFn   func()
}

// Medium returns "mem" or "disk".
func (b *BufferedBlob) Medium() string {
	return b.medium
}

// Size returns the exact byte length of the buffered blob.
func (b *BufferedBlob) Size() int64 {
	return b.size
}

// Open returns a fresh io.ReadCloser positioned at offset 0.
// Closing the returned reader does NOT release the underlying buffer; call BufferedBlob.Close() when done.
func (b *BufferedBlob) Open() (io.ReadCloser, error) {
	if b.medium == "mem" {
		return io.NopCloser(bytes.NewReader(b.data)), nil
	}
	if b.file == nil {
		return nil, fmt.Errorf("buffered blob file is already closed")
	}
	if _, err := b.file.Seek(0, io.SeekStart); err != nil {
		return nil, fmt.Errorf("seek buffered blob file: %w", err)
	}
	return io.NopCloser(b.file), nil
}

// Close deletes any temporary file, clears memory references, and releases the pool quota.
func (b *BufferedBlob) Close() error {
	var closeErr error
	b.releaseOnce.Do(func() {
		b.data = nil
		if b.file != nil {
			if err := b.file.Close(); err != nil {
				closeErr = err
			}
			b.file = nil
		}
		if b.filePath != "" {
			if err := os.Remove(b.filePath); err != nil && !os.IsNotExist(err) && closeErr == nil {
				closeErr = err
			}
			b.filePath = ""
		}
		if b.releaseFn != nil {
			b.releaseFn()
		}
	})
	return closeErr
}

// AcquireAndFill reserves buffer budget (applying backpressure when full), drains src into memory or disk,
// and returns a BufferedBlob ready for one or more upload attempts.
func (p *BlobBufferPool) AcquireAndFill(ctx context.Context, expectedSize int64, openSrc func() (io.ReadCloser, int64, error), wrapReader func(io.Reader, int64) (io.Reader, func())) (*BufferedBlob, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	useMem, weight, err := p.reserve(ctx, expectedSize)
	if err != nil {
		return nil, err
	}

	release := func() {
		if useMem {
			p.memSem.Release(weight)
		} else {
			p.diskSem.Release(weight)
		}
	}

	src, actualSize, err := openSrc()
	if err != nil {
		release()
		return nil, err
	}
	defer src.Close()

	totalHint := actualSize
	if totalHint <= 0 {
		totalHint = expectedSize
	}

	var reader io.Reader = src
	var stopMonitor func()
	if wrapReader != nil {
		reader, stopMonitor = wrapReader(src, totalHint)
		defer stopMonitor()
	}

	if useMem {
		buf := bytes.NewBuffer(nil)
		if totalHint > 0 && totalHint <= p.memBlobMax {
			buf.Grow(int(totalHint))
		}
		n, err := io.Copy(buf, reader)
		if err != nil {
			release()
			return nil, err
		}
		return &BufferedBlob{
			medium:    "mem",
			size:      n,
			data:      buf.Bytes(),
			releaseFn: release,
		}, nil
	}

	if p.tempDir != "" {
		if err := os.MkdirAll(p.tempDir, 0o755); err != nil {
			release()
			return nil, fmt.Errorf("create temp buffer dir %s: %w", p.tempDir, err)
		}
	}

	tmpFile, err := os.CreateTemp(p.tempDir, "image-syncer-blob-*.tmp")
	if err != nil {
		release()
		return nil, fmt.Errorf("create temp blob file: %w", err)
	}
	tmpPath := tmpFile.Name()

	n, err := io.Copy(tmpFile, reader)
	if err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		release()
		return nil, err
	}

	return &BufferedBlob{
		medium:    "disk",
		size:      n,
		file:      tmpFile,
		filePath:  tmpPath,
		releaseFn: release,
	}, nil
}

// sliceWriterAt implements io.WriterAt on top of a pre-allocated byte slice.
type sliceWriterAt struct {
	buf []byte
}

func (s *sliceWriterAt) WriteAt(p []byte, off int64) (int, error) {
	if off < 0 || off+int64(len(p)) > int64(len(s.buf)) {
		return 0, fmt.Errorf("writeAt out of bounds: offset=%d len=%d cap=%d", off, len(p), len(s.buf))
	}
	copy(s.buf[off:], p)
	return len(p), nil
}

// AcquireTarget reserves memory or disk buffer budget for totalSize and returns an io.WriterAt
// suitable for parallel chunked writes, along with a finalize() function returning the BufferedBlob
// and an abort() function to clean up on failure.
func (p *BlobBufferPool) AcquireTarget(ctx context.Context, totalSize int64) (
	target io.WriterAt,
	finalize func() *BufferedBlob,
	abort func() error,
	verifyDigest func() (digest.Digest, error),
	err error,
) {
	if err := ctx.Err(); err != nil {
		return nil, nil, nil, nil, err
	}

	useMem, weight, err := p.reserve(ctx, totalSize)
	if err != nil {
		return nil, nil, nil, nil, err
	}

	release := func() {
		if useMem {
			p.memSem.Release(weight)
		} else {
			p.diskSem.Release(weight)
		}
	}

	if useMem {
		data := make([]byte, totalSize)
		var released gosync.Once
		abortFn := func() error {
			released.Do(func() {
				data = nil
				release()
			})
			return nil
		}
		finalizeFn := func() *BufferedBlob {
			return &BufferedBlob{
				medium:    "mem",
				size:      totalSize,
				data:      data,
				releaseFn: release,
			}
		}
		verifyFn := func() (digest.Digest, error) {
			return digest.FromBytes(data), nil
		}
		return &sliceWriterAt{buf: data}, finalizeFn, abortFn, verifyFn, nil
	}

	if p.tempDir != "" {
		if err := os.MkdirAll(p.tempDir, 0o755); err != nil {
			release()
			return nil, nil, nil, nil, fmt.Errorf("create temp buffer dir %s: %w", p.tempDir, err)
		}
	}

	tmpFile, err := os.CreateTemp(p.tempDir, "image-syncer-blob-*.tmp")
	if err != nil {
		release()
		return nil, nil, nil, nil, fmt.Errorf("create temp blob file: %w", err)
	}
	tmpPath := tmpFile.Name()

	if err := tmpFile.Truncate(totalSize); err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		release()
		return nil, nil, nil, nil, fmt.Errorf("preallocate temp blob file: %w", err)
	}

	var released gosync.Once
	abortFn := func() error {
		var rErr error
		released.Do(func() {
			rErr = tmpFile.Close()
			if rmErr := os.Remove(tmpPath); rmErr != nil && !os.IsNotExist(rmErr) && rErr == nil {
				rErr = rmErr
			}
			release()
		})
		return rErr
	}
	finalizeFn := func() *BufferedBlob {
		return &BufferedBlob{
			medium:    "disk",
			size:      totalSize,
			file:      tmpFile,
			filePath:  tmpPath,
			releaseFn: release,
		}
	}
	verifyFn := func() (digest.Digest, error) {
		if _, err := tmpFile.Seek(0, io.SeekStart); err != nil {
			return "", err
		}
		return digest.FromReader(tmpFile)
	}

	return tmpFile, finalizeFn, abortFn, verifyFn, nil
}

// reserve decides whether to use memory or disk and acquires the corresponding weighted quota.
func (p *BlobBufferPool) reserve(ctx context.Context, expectedSize int64) (useMem bool, weight int64, err error) {
	// Eligible for memory if size is known and within MemBlobMax.
	if p.memSem != nil && expectedSize > 0 && expectedSize <= p.memBlobMax {
		w := expectedSize
		if w > p.memLimit {
			w = p.memLimit
		}
		// Fast path: grab memory immediately if available; otherwise spill to disk when disk buffer is enabled.
		if p.memSem.TryAcquire(w) {
			return true, w, nil
		}
		if p.diskSem == nil {
			if err := p.memSem.Acquire(ctx, w); err != nil {
				return false, 0, err
			}
			return true, w, nil
		}
	}

	if p.diskSem != nil {
		w := expectedSize
		if w <= 0 {
			w = unknownBlobWeight
		}
		// Clamp weight to diskLimit so a single huge blob never deadlocks the semaphore.
		if w > p.diskLimit {
			w = p.diskLimit
		}
		if err := p.diskSem.Acquire(ctx, w); err != nil {
			return false, 0, err
		}
		return false, w, nil
	}

	// Disk buffer disabled, memory buffer enabled (including unknown size or > memBlobMax).
	w := expectedSize
	if w <= 0 {
		w = p.memBlobMax
	}
	if w > p.memLimit {
		w = p.memLimit
	}
	if err := p.memSem.Acquire(ctx, w); err != nil {
		return false, 0, err
	}
	return true, w, nil
}
