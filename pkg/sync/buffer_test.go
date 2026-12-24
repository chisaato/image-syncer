package sync

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestBlobBufferPool_DisabledWhenBothZero(t *testing.T) {
	pool := NewBlobBufferPool(BlobBufferOptions{})
	if pool != nil {
		t.Fatalf("expected nil pool when mem and disk limits are 0")
	}
}

func TestBlobBufferPool_MemoryAndReopen(t *testing.T) {
	pool := NewBlobBufferPool(BlobBufferOptions{
		MemLimit:   1024,
		MemBlobMax: 512,
		DiskLimit:  2048,
		TempDir:    t.TempDir(),
	})

	payload := bytes.Repeat([]byte("a"), 256)
	b, err := pool.AcquireAndFill(context.Background(), int64(len(payload)), func() (io.ReadCloser, int64, error) {
		return io.NopCloser(bytes.NewReader(payload)), int64(len(payload)), nil
	}, nil)
	if err != nil {
		t.Fatalf("AcquireAndFill failed: %v", err)
	}
	defer b.Close()

	if b.Medium() != "mem" {
		t.Fatalf("expected mem medium, got %s", b.Medium())
	}
	if b.Size() != int64(len(payload)) {
		t.Fatalf("expected size %d, got %d", len(payload), b.Size())
	}

	// Verify multiple Open() calls return identical bytes (for upload retries).
	for i := 0; i < 2; i++ {
		rc, err := b.Open()
		if err != nil {
			t.Fatalf("Open #%d failed: %v", i+1, err)
		}
		got, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil {
			t.Fatalf("ReadAll #%d failed: %v", i+1, err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("Open #%d payload mismatch", i+1)
		}
	}
}

func TestBlobBufferPool_DiskSpilloverAndCleanup(t *testing.T) {
	tmpDir := t.TempDir()
	pool := NewBlobBufferPool(BlobBufferOptions{
		MemLimit:   512,
		MemBlobMax: 256,
		DiskLimit:  4096,
		TempDir:    tmpDir,
	})

	payload := bytes.Repeat([]byte("b"), 1024)
	b, err := pool.AcquireAndFill(context.Background(), int64(len(payload)), func() (io.ReadCloser, int64, error) {
		return io.NopCloser(bytes.NewReader(payload)), int64(len(payload)), nil
	}, nil)
	if err != nil {
		t.Fatalf("AcquireAndFill failed: %v", err)
	}

	if b.Medium() != "disk" {
		t.Fatalf("expected disk medium, got %s", b.Medium())
	}

	// Verify temp file exists and can be reopened multiple times.
	entries, err := os.ReadDir(tmpDir)
	if err != nil || len(entries) != 1 {
		t.Fatalf("expected 1 temp file in %s, got %d (err=%v)", tmpDir, len(entries), err)
	}
	tmpPath := filepath.Join(tmpDir, entries[0].Name())

	for i := 0; i < 2; i++ {
		rc, err := b.Open()
		if err != nil {
			t.Fatalf("Open #%d failed: %v", i+1, err)
		}
		got, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil {
			t.Fatalf("ReadAll #%d failed: %v", i+1, err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("Open #%d disk payload mismatch", i+1)
		}
	}

	if err := b.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if _, err := os.Stat(tmpPath); !os.IsNotExist(err) {
		t.Fatalf("expected temp file %s to be deleted after Close", tmpPath)
	}
}

func TestBlobBufferPool_BackpressureBlocksUntilReleased(t *testing.T) {
	pool := NewBlobBufferPool(BlobBufferOptions{
		MemLimit:  0,
		DiskLimit: 1024,
		TempDir:   t.TempDir(),
	})

	payload := bytes.Repeat([]byte("c"), 1024)
	first, err := pool.AcquireAndFill(context.Background(), 1024, func() (io.ReadCloser, int64, error) {
		return io.NopCloser(bytes.NewReader(payload)), 1024, nil
	}, nil)
	if err != nil {
		t.Fatalf("first AcquireAndFill failed: %v", err)
	}

	acquiredSecond := make(chan *BufferedBlob, 1)
	errCh := make(chan error, 1)
	go func() {
		b, err := pool.AcquireAndFill(context.Background(), 1024, func() (io.ReadCloser, int64, error) {
			return io.NopCloser(bytes.NewReader(payload)), 1024, nil
		}, nil)
		if err != nil {
			errCh <- err
			return
		}
		acquiredSecond <- b
	}()

	select {
	case <-acquiredSecond:
		t.Fatalf("second AcquireAndFill should have blocked on disk backpressure")
	case err := <-errCh:
		t.Fatalf("unexpected error: %v", err)
	case <-time.After(80 * time.Millisecond):
		// Expected: blocked by backpressure.
	}

	// Releasing first buffer must unblock second.
	if err := first.Close(); err != nil {
		t.Fatalf("first.Close failed: %v", err)
	}

	select {
	case second := <-acquiredSecond:
		defer second.Close()
		if second.Size() != 1024 {
			t.Fatalf("expected second size 1024, got %d", second.Size())
		}
	case err := <-errCh:
		t.Fatalf("second AcquireAndFill failed: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatalf("second AcquireAndFill did not unblock after release")
	}
}

func TestBlobBufferPool_OversizedBlobDoesNotDeadlock(t *testing.T) {
	pool := NewBlobBufferPool(BlobBufferOptions{
		MemLimit:  0,
		DiskLimit: 512,
		TempDir:   t.TempDir(),
	})

	payload := bytes.Repeat([]byte("d"), 2048)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	b, err := pool.AcquireAndFill(ctx, int64(len(payload)), func() (io.ReadCloser, int64, error) {
		return io.NopCloser(bytes.NewReader(payload)), int64(len(payload)), nil
	}, nil)
	if err != nil {
		t.Fatalf("oversized blob AcquireAndFill failed: %v", err)
	}
	defer b.Close()

	if b.Size() != int64(len(payload)) {
		t.Fatalf("expected size %d, got %d", len(payload), b.Size())
	}
}
