package sync

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/opencontainers/go-digest"
	"github.com/sirupsen/logrus"
	"go.podman.io/image/v5/types"
)

func TestChunkedPull_BearerAuthRedirectAndRetry(t *testing.T) {
	// 5 MiB random payload (> minChunkedPullSize of 4 MiB)
	const payloadSize = 5 << 20
	payload := make([]byte, payloadSize)
	if _, err := rand.Read(payload); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	wantDigest := digest.FromBytes(payload)

	// Token server
	tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"token":"test-secret-token"}`))
	}))
	defer tokenSrv.Close()

	// CDN blob server supporting Range requests, failing once mid-stream on chunk 2 to verify resume.
	var chunk2FailedOnce atomic.Bool
	cdnSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rng := r.Header.Get("Range")
		if !strings.HasPrefix(rng, "bytes=") {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload)
			return
		}
		parts := strings.Split(strings.TrimPrefix(rng, "bytes="), "-")
		start, _ := strconv.ParseInt(parts[0], 10, 64)
		end, _ := strconv.ParseInt(parts[1], 10, 64)
		if end >= payloadSize {
			end = payloadSize - 1
		}

		// Simulate transient 503 on second chunk's first attempt.
		if start == 1<<20 && chunk2FailedOnce.CompareAndSwap(false, true) {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}

		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, payloadSize))
		w.Header().Set("Content-Length", strconv.FormatInt(end-start+1, 10))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(payload[start : end+1])
	}))
	defer cdnSrv.Close()

	// Registry server requiring Bearer auth and redirecting to CDN with 307.
	regSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-secret-token" {
			w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer realm="%s/token",service="test",scope="repository:demo/app:pull"`, tokenSrv.URL))
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		http.Redirect(w, r, cdnSrv.URL+r.URL.Path, http.StatusTemporaryRedirect)
	}))
	defer regSrv.Close()

	pool := NewBlobBufferPool(BlobBufferOptions{
		MemLimit:  0,
		DiskLimit: 16 << 20,
		TempDir:   t.TempDir(),
	})

	logger := logrus.New()
	logger.SetOutput(io.Discard)

	regHost := strings.TrimPrefix(regSrv.URL, "http://")
	src, err := NewLazyImageSource(context.Background(), regHost, "demo/app", "latest", "user", "pass", true, nil)
	if err != nil {
		t.Fatalf("NewLazyImageSource: %v", err)
	}

	var finalizeFn func() *BufferedBlob
	var verifyFn func() (digest.Digest, error)

	n, err := src.PullBlobChunked(
		context.Background(),
		types.BlobInfo{Digest: wantDigest, Size: payloadSize},
		ChunkedPullOptions{
			Threads:      4,
			ChunkSize:    1 << 20,
			StallTimeout: 5 * time.Second,
			Logger:       logger,
		},
		func(totalSize int64) (io.WriterAt, func() error, func(), error) {
			target, fin, abort, ver, acqErr := pool.AcquireTarget(context.Background(), totalSize)
			if acqErr != nil {
				return nil, nil, nil, acqErr
			}
			finalizeFn = fin
			verifyFn = ver
			return target, abort, nil, nil
		},
		func() (digest.Digest, error) {
			return verifyFn()
		},
	)
	if err != nil {
		t.Fatalf("PullBlobChunked failed: %v", err)
	}
	if n != payloadSize {
		t.Fatalf("expected %d bytes, got %d", payloadSize, n)
	}
	if !chunk2FailedOnce.Load() {
		t.Fatalf("expected chunk 2 transient failure to be exercised")
	}

	bufBlob := finalizeFn()
	defer bufBlob.Close()

	rc, err := bufBlob.Open()
	if err != nil {
		t.Fatalf("bufBlob.Open: %v", err)
	}
	got, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("downloaded payload mismatch")
	}
}

func TestChunkedPull_FallbackWhenRangeUnsupported(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", strconv.Itoa(5<<20))
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	regHost := strings.TrimPrefix(srv.URL, "http://")
	src, err := NewLazyImageSource(context.Background(), regHost, "demo/app", "latest", "", "", true, nil)
	if err != nil {
		t.Fatalf("NewLazyImageSource: %v", err)
	}

	_, err = src.PullBlobChunked(
		context.Background(),
		types.BlobInfo{Digest: digest.FromBytes([]byte("dummy")), Size: 5 << 20},
		ChunkedPullOptions{Threads: 4, ChunkSize: 1 << 20},
		func(totalSize int64) (io.WriterAt, func() error, func(), error) {
			t.Fatalf("prepareTarget should not be called when Range is unsupported")
			return nil, nil, nil, nil
		},
		nil,
	)
	if !errors.Is(err, ErrRangeNotSupported) {
		t.Fatalf("expected ErrRangeNotSupported, got %v", err)
	}
}

func TestImageSource_ResolvePullEndpointsFromRegistriesConf(t *testing.T) {
	confDir := t.TempDir()
	confPath := filepath.Join(confDir, "registries.conf")
	content := `
[[registry]]
prefix = "ghcr.io"
location = "ghcr.io"

[[registry.mirror]]
location = "ghcr.scgit.top"

[[registry.mirror]]
location = "ghcr-d.misakacloud.moe:6483"
`
	if err := os.WriteFile(confPath, []byte(content), 0o644); err != nil {
		t.Fatalf("write registries.conf: %v", err)
	}

	emptyDropInDir := filepath.Join(confDir, "conf.d")
	if err := os.MkdirAll(emptyDropInDir, 0o755); err != nil {
		t.Fatalf("mkdir conf.d: %v", err)
	}

	src, err := NewLazyImageSource(context.Background(), "ghcr.io", "chisaato/stack", "steamcmd-custom", "", "", false, nil)
	if err != nil {
		t.Fatalf("NewLazyImageSource: %v", err)
	}
	src.SetRegistriesConf(confPath, emptyDropInDir)

	eps := src.resolvePullEndpoints()
	if len(eps) != 3 {
		t.Fatalf("expected 3 endpoints (2 mirrors + origin), got %d: %+v", len(eps), eps)
	}
	if eps[0].registry != "ghcr.scgit.top" || eps[1].registry != "ghcr-d.misakacloud.moe:6483" || eps[2].registry != "ghcr.io" {
		t.Fatalf("unexpected endpoint order: %+v", eps)
	}
}
