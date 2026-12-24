package sync

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	gosync "sync"
	"sync/atomic"
	"time"

	"github.com/docker/go-units"
	"github.com/opencontainers/go-digest"
	"github.com/sirupsen/logrus"
	"go.podman.io/image/v5/pkg/sysregistriesv2"
	"go.podman.io/image/v5/types"
)

const (
	// DefaultPullChunkSize is the default per-chunk size for multi-threaded Range pulls.
	DefaultPullChunkSize int64 = 8 << 20 // 8 MiB
	// minChunkedPullSize is the minimum blob size below which single-stream pull is used.
	minChunkedPullSize int64 = 4 << 20 // 4 MiB
	maxChunkRetries          = 5
)

// ErrRangeNotSupported indicates the upstream does not support HTTP Range requests.
var ErrRangeNotSupported = errors.New("upstream does not support HTTP Range requests")

// ChunkedPullOptions configures multi-threaded Range-based blob downloading.
type ChunkedPullOptions struct {
	Threads          int
	ChunkSize        int64
	ProgressInterval time.Duration
	StallTimeout     time.Duration
	Logger           *logrus.Logger
}

type pullEndpoint struct {
	registry string
	repo     string
	insecure bool
}

// resolvePullEndpoints returns mirror endpoints from registries.conf followed by the original source.
func (i *ImageSource) resolvePullEndpoints() []pullEndpoint {
	var endpoints []pullEndpoint
	seen := make(map[string]struct{})
	add := func(reg, repo string, insecure bool) {
		key := reg + "/" + repo
		if _, ok := seen[key]; ok {
			return
		}
		seen[key] = struct{}{}
		endpoints = append(endpoints, pullEndpoint{
			registry: reg,
			repo:     repo,
			insecure: insecure,
		})
	}

	fullRef := i.registry + "/" + i.repository
	if regCfg, err := sysregistriesv2.FindRegistry(i.sysctx, fullRef); err == nil && regCfg != nil {
		for _, m := range regCfg.Mirrors {
			if m.Location == "" {
				continue
			}
			// Mirror replaces the registry prefix.
			add(m.Location, i.repository, m.Insecure || i.insecure)
		}
		if regCfg.Location != "" && regCfg.Location != i.registry {
			add(regCfg.Location, i.repository, regCfg.Insecure || i.insecure)
		}
	}

	add(i.registry, i.repository, i.insecure)
	return endpoints
}

// PullBlobChunked downloads a blob into target (io.WriterAt) using multiple parallel HTTP/1.1 Range connections.
// Returns (writtenBytes, ErrRangeNotSupported) if no endpoint supports Range, allowing caller to fall back cleanly.
func (i *ImageSource) PullBlobChunked(
	ctx context.Context,
	blobInfo types.BlobInfo,
	opts ChunkedPullOptions,
	prepareTarget func(totalSize int64) (io.WriterAt, func() error, func(), error),
	verifyDigest func() (digest.Digest, error),
) (int64, error) {
	threads := opts.Threads
	if threads <= 1 {
		return 0, ErrRangeNotSupported
	}
	if blobInfo.Size > 0 && blobInfo.Size < minChunkedPullSize {
		return 0, ErrRangeNotSupported
	}
	chunkSize := opts.ChunkSize
	if chunkSize <= 0 {
		chunkSize = DefaultPullChunkSize
	}

	endpoints := i.resolvePullEndpoints()
	var lastErr error

	for _, ep := range endpoints {
		if err := ctx.Err(); err != nil {
			return 0, err
		}

		scheme := "https"
		if ep.insecure {
			scheme = "http"
		}
		blobURL := fmt.Sprintf("%s://%s/v2/%s/blobs/%s", scheme, ep.registry, ep.repo, blobInfo.Digest.String())

		n, err := downloadRangeFromURL(ctx, blobURL, blobInfo, i.username, i.password, ep.insecure, threads, chunkSize, opts, prepareTarget, verifyDigest)
		if err == nil {
			return n, nil
		}
		lastErr = err
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return 0, err
		}
		if opts.Logger != nil {
			opts.Logger.Debugf("Chunked pull from %s failed (%v), trying next endpoint", ep.registry, err)
		}
	}

	if lastErr == nil {
		return 0, ErrRangeNotSupported
	}
	return 0, lastErr
}

// newHTTP1Client creates an HTTP/1.1-only client with a dedicated transport so parallel workers
// open independent TCP connections instead of multiplexing over a single HTTP/2 stream.
func newHTTP1Client(insecure bool) *http.Client {
	tr := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		TLSClientConfig: &tls.Config{
			InsecureSkipVerify: insecure, //nolint:gosec // controlled by explicit registry insecure config
		},
		ForceAttemptHTTP2:     false,
		TLSNextProto:          make(map[string]func(authority string, c *tls.Conn) http.RoundTripper),
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
		IdleConnTimeout:       60 * time.Second,
		MaxIdleConns:          4,
		MaxIdleConnsPerHost:   4,
	}
	return &http.Client{Transport: tr}
}

type rangeSegment struct {
	index   int
	start   int64
	end     int64 // inclusive
	done    int64
	retries int
}

// downloadRangeFromURL probes Range support, downloads chunks concurrently with independent HTTP/1.1 transports,
// and verifies the resulting blob digest.
func downloadRangeFromURL(
	ctx context.Context,
	blobURL string,
	blobInfo types.BlobInfo,
	username, password string,
	insecure bool,
	threads int,
	chunkSize int64,
	opts ChunkedPullOptions,
	prepareTarget func(totalSize int64) (io.WriterAt, func() error, func(), error),
	verifyDigest func() (digest.Digest, error),
) (int64, error) {
	probeClient := newHTTP1Client(insecure)
	defer probeClient.CloseIdleConnections()

	authHeader, totalSize, supportsRange, err := probeRangeEndpoint(ctx, probeClient, blobURL, username, password)
	if err != nil {
		return 0, err
	}
	if !supportsRange || totalSize <= 0 {
		return 0, ErrRangeNotSupported
	}
	if totalSize < minChunkedPullSize {
		return 0, ErrRangeNotSupported
	}

	target, cleanupOnErr, doneTarget, err := prepareTarget(totalSize)
	if err != nil {
		return 0, err
	}

	// Build chunk list.
	var segments []*rangeSegment
	for offset, idx := int64(0), 0; offset < totalSize; offset, idx = offset+chunkSize, idx+1 {
		end := offset + chunkSize - 1
		if end >= totalSize {
			end = totalSize - 1
		}
		segments = append(segments, &rangeSegment{
			index: idx,
			start: offset,
			end:   end,
		})
	}

	workerCount := threads
	if workerCount > len(segments) {
		workerCount = len(segments)
	}

	if opts.Logger != nil {
		opts.Logger.Debugf("Starting chunked pull (%d workers, %d chunks of %s) from %s (total=%s)",
			workerCount, len(segments), units.HumanSize(float64(chunkSize)), blobURL, units.HumanSize(float64(totalSize)))
	}

	pullCtx, cancelPull := context.WithCancel(ctx)
	defer cancelPull()

	var (
		mu          gosync.Mutex
		queue       = append([]*rangeSegment(nil), segments...)
		inFlight    int
		firstErr    error
		transferred atomic.Int64
		authMu      gosync.RWMutex
		currentAuth = authHeader
		cond        = gosync.NewCond(&mu)
	)

	getAuth := func() string {
		authMu.RLock()
		defer authMu.RUnlock()
		return currentAuth
	}
	refreshAuth := func(wwwAuth string) {
		if wwwAuth == "" {
			return
		}
		if tok, err := fetchBearerToken(pullCtx, probeClient, wwwAuth, username, password); err == nil && tok != "" {
			authMu.Lock()
			currentAuth = "Bearer " + tok
			authMu.Unlock()
		}
	}

	// Optional periodic progress reporter for aggregate chunked pull throughput.
	stopProgress := make(chan struct{})
	if opts.ProgressInterval > 0 && opts.Logger != nil {
		go func() {
			ticker := time.NewTicker(opts.ProgressInterval)
			defer ticker.Stop()
			startTime := time.Now()
			lastTime := startTime
			var lastBytes int64
			label := blobInfo.Digest.String()
			if idx := strings.Index(label, ":"); idx >= 0 && len(label) > idx+13 {
				label = label[:idx+13]
			}
			for {
				select {
				case <-stopProgress:
					return
				case <-pullCtx.Done():
					return
				case now := <-ticker.C:
					cur := transferred.Load()
					delta := cur - lastBytes
					inst := float64(0)
					if dt := now.Sub(lastTime).Seconds(); dt > 0 {
						inst = float64(delta) / dt
					}
					avg := float64(0)
					if tt := now.Sub(startTime).Seconds(); tt > 0 {
						avg = float64(cur) / tt
					}
					opts.Logger.Infof("Progress [download-chunked] %s: %s/%s (%s), speed=%s/s, avg=%s/s, elapsed=%s",
						label,
						units.HumanSize(float64(cur)),
						units.HumanSize(float64(totalSize)),
						formatPercent(cur, totalSize),
						units.HumanSize(inst),
						units.HumanSize(avg),
						now.Sub(startTime).Round(time.Second),
					)
					lastTime = now
					lastBytes = cur
				}
			}
		}()
	}

	// Wake waiting workers if parent context cancels.
	stopCancelWatch := context.AfterFunc(pullCtx, func() {
		mu.Lock()
		cond.Broadcast()
		mu.Unlock()
	})
	defer stopCancelWatch()

	var wg gosync.WaitGroup
	for w := 0; w < workerCount; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			workerClient := newHTTP1Client(insecure)
			defer workerClient.CloseIdleConnections()

			buf := make([]byte, 32*1024)

			for {
				mu.Lock()
				for len(queue) == 0 && inFlight > 0 && firstErr == nil && pullCtx.Err() == nil {
					cond.Wait()
				}
				if firstErr != nil || pullCtx.Err() != nil || (len(queue) == 0 && inFlight == 0) {
					mu.Unlock()
					return
				}
				seg := queue[0]
				queue = queue[1:]
				inFlight++
				mu.Unlock()

				err := fetchSegment(pullCtx, workerClient, blobURL, getAuth, refreshAuth, seg, target, buf, &transferred, opts.StallTimeout)

				mu.Lock()
				inFlight--
				if err != nil {
					if pullCtx.Err() == nil && seg.retries < maxChunkRetries && !errors.Is(err, ErrRangeNotSupported) {
						seg.retries++
						backoff := time.Duration(seg.retries)*time.Second + time.Duration(rand.Int64N(int64(300*time.Millisecond)))
						if opts.Logger != nil {
							opts.Logger.Debugf("Chunk #%d [%d-%d] failed (%v), retry %d/%d in %s",
								seg.index, seg.start+seg.done, seg.end, err, seg.retries, maxChunkRetries, backoff)
						}
						mu.Unlock()

						timer := time.NewTimer(backoff)
						select {
						case <-pullCtx.Done():
							timer.Stop()
							return
						case <-timer.C:
						}

						mu.Lock()
						queue = append(queue, seg)
						cond.Broadcast()
						mu.Unlock()
						continue
					}
					if firstErr == nil {
						firstErr = err
						cancelPull()
					}
				}
				cond.Broadcast()
				mu.Unlock()
			}
		}()
	}

	wg.Wait()
	close(stopProgress)

	if firstErr != nil {
		if cleanupOnErr != nil {
			_ = cleanupOnErr()
		}
		return 0, firstErr
	}
	if err := ctx.Err(); err != nil {
		if cleanupOnErr != nil {
			_ = cleanupOnErr()
		}
		return 0, err
	}

	if transferred.Load() != totalSize {
		if cleanupOnErr != nil {
			_ = cleanupOnErr()
		}
		return 0, fmt.Errorf("chunked pull size mismatch: got %d, want %d", transferred.Load(), totalSize)
	}

	if verifyDigest != nil && blobInfo.Digest != "" {
		gotDigest, err := verifyDigest()
		if err != nil {
			if cleanupOnErr != nil {
				_ = cleanupOnErr()
			}
			return 0, fmt.Errorf("verify chunked blob digest: %w", err)
		}
		if gotDigest != blobInfo.Digest {
			if cleanupOnErr != nil {
				_ = cleanupOnErr()
			}
			return 0, fmt.Errorf("chunked blob digest mismatch: got %s, want %s", gotDigest, blobInfo.Digest)
		}
	}

	if doneTarget != nil {
		doneTarget()
	}
	return totalSize, nil
}

func fetchSegment(
	ctx context.Context,
	client *http.Client,
	blobURL string,
	getAuth func() string,
	refreshAuth func(wwwAuth string),
	seg *rangeSegment,
	target io.WriterAt,
	buf []byte,
	transferred *atomic.Int64,
	stallTimeout time.Duration,
) error {
	reqStart := seg.start + seg.done
	if reqStart > seg.end {
		return nil
	}

	segCtx, cancelSeg := context.WithCancel(ctx)
	defer cancelSeg()

	req, err := http.NewRequestWithContext(segCtx, http.MethodGet, blobURL, nil)
	if err != nil {
		return err
	}
	req.Host = req.URL.Host
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", reqStart, seg.end))
	req.Header.Set("Accept-Encoding", "identity")
	if auth := getAuth(); auth != "" {
		req.Header.Set("Authorization", auth)
	}

	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusUnauthorized {
		refreshAuth(resp.Header.Get("WWW-Authenticate"))
		return fmt.Errorf("chunk %d unauthorized (401)", seg.index)
	}
	if resp.StatusCode == http.StatusOK {
		if reqStart > 0 {
			return ErrRangeNotSupported
		}
		return ErrRangeNotSupported
	}
	if resp.StatusCode != http.StatusPartialContent {
		return fmt.Errorf("chunk %d unexpected HTTP status %d", seg.index, resp.StatusCode)
	}

	// Verify Content-Range starts at reqStart to prevent writing wrong offsets.
	if cr := resp.Header.Get("Content-Range"); cr != "" {
		gotStart, _, _, err := parseContentRangeHeader(cr)
		if err != nil {
			return fmt.Errorf("chunk %d invalid Content-Range %q: %w", seg.index, cr, err)
		}
		if gotStart != reqStart {
			return fmt.Errorf("chunk %d Content-Range start mismatch: got %d, want %d", seg.index, gotStart, reqStart)
		}
	}

	// Per-chunk stall watchdog.
	var lastProg atomic.Int64
	lastProg.Store(time.Now().UnixNano())
	var stalled atomic.Bool
	stopWatch := make(chan struct{})
	if stallTimeout > 0 {
		go func() {
			checkEvery := stallTimeout / 4
			if checkEvery < 50*time.Millisecond {
				checkEvery = 50 * time.Millisecond
			}
			if checkEvery > 2*time.Second {
				checkEvery = 2 * time.Second
			}
			ticker := time.NewTicker(checkEvery)
			defer ticker.Stop()
			for {
				select {
				case <-stopWatch:
					return
				case <-segCtx.Done():
					return
				case now := <-ticker.C:
					if now.Sub(time.Unix(0, lastProg.Load())) >= stallTimeout {
						stalled.Store(true)
						cancelSeg()
						_ = resp.Body.Close()
						return
					}
				}
			}
		}()
	}
	defer close(stopWatch)

	expectedRemain := seg.end - reqStart + 1
	var written int64
	for written < expectedRemain {
		n, readErr := resp.Body.Read(buf)
		if n > 0 {
			lastProg.Store(time.Now().UnixNano())
			toWrite := int64(n)
			if written+toWrite > expectedRemain {
				toWrite = expectedRemain - written
			}
			if _, wErr := target.WriteAt(buf[:toWrite], reqStart+written); wErr != nil {
				return fmt.Errorf("chunk %d writeAt offset %d: %w", seg.index, reqStart+written, wErr)
			}
			written += toWrite
			seg.done += toWrite
			transferred.Add(toWrite)
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				break
			}
			if stalled.Load() {
				return fmt.Errorf("chunk %d stalled after %d bytes", seg.index, seg.done)
			}
			return readErr
		}
	}

	if written < expectedRemain {
		return io.ErrUnexpectedEOF
	}
	return nil
}

// probeRangeEndpoint negotiates Bearer/Basic auth if needed and verifies Range support + total size.
func probeRangeEndpoint(ctx context.Context, client *http.Client, blobURL, username, password string) (authHeader string, totalSize int64, supportsRange bool, err error) {
	doProbe := func(method, rangeVal, auth string) (*http.Response, error) {
		req, err := http.NewRequestWithContext(ctx, method, blobURL, nil)
		if err != nil {
			return nil, err
		}
		req.Host = req.URL.Host
		req.Header.Set("Accept-Encoding", "identity")
		if rangeVal != "" {
			req.Header.Set("Range", rangeVal)
		}
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		return client.Do(req)
	}

	// Step 1: Try GET bytes=0-0 directly (most reliable across GHCR, DockerHub, CF Workers, S3/R2).
	resp, err := doProbe(http.MethodGet, "bytes=0-0", "")
	if err != nil {
		return "", 0, false, err
	}
	if resp.StatusCode == http.StatusUnauthorized {
		wwwAuth := resp.Header.Get("WWW-Authenticate")
		_ = resp.Body.Close()

		tok, tokErr := fetchBearerToken(ctx, client, wwwAuth, username, password)
		if tokErr != nil {
			return "", 0, false, tokErr
		}
		if tok != "" {
			authHeader = "Bearer " + tok
		}
		resp, err = doProbe(http.MethodGet, "bytes=0-0", authHeader)
		if err != nil {
			return "", 0, false, err
		}
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))

	if resp.StatusCode == http.StatusPartialContent {
		_, _, total, crErr := parseContentRangeHeader(resp.Header.Get("Content-Range"))
		if crErr == nil && total > 0 {
			return authHeader, total, true, nil
		}
		return authHeader, 0, false, nil
	}

	if resp.StatusCode == http.StatusOK {
		return authHeader, resp.ContentLength, false, nil
	}

	return authHeader, 0, false, fmt.Errorf("probe %s returned HTTP %d", blobURL, resp.StatusCode)
}

var bearerParamRe = regexp.MustCompile(`([a-zA-Z0-9_-]+)="([^"]*)"`)

func fetchBearerToken(ctx context.Context, client *http.Client, wwwAuth, username, password string) (string, error) {
	lower := strings.ToLower(strings.TrimSpace(wwwAuth))
	if !strings.HasPrefix(lower, "bearer ") {
		return "", fmt.Errorf("unsupported WWW-Authenticate challenge: %s", wwwAuth)
	}

	params := make(map[string]string)
	for _, m := range bearerParamRe.FindAllStringSubmatch(wwwAuth, -1) {
		params[strings.ToLower(m[1])] = m[2]
	}

	realm := params["realm"]
	if realm == "" {
		return "", fmt.Errorf("missing realm in WWW-Authenticate: %s", wwwAuth)
	}

	u, err := url.Parse(realm)
	if err != nil {
		return "", err
	}
	q := u.Query()
	if svc := params["service"]; svc != "" {
		q.Set("service", svc)
	}
	if scope := params["scope"]; scope != "" {
		q.Set("scope", scope)
	}
	u.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return "", err
	}
	if username != "" && password != "" {
		req.SetBasicAuth(username, password)
	}

	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("token endpoint %s returned HTTP %d", realm, resp.StatusCode)
	}

	var payload struct {
		Token       string `json:"token"`
		AccessToken string `json:"access_token"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return "", err
	}
	if payload.Token != "" {
		return payload.Token, nil
	}
	return payload.AccessToken, nil
}

func parseContentRangeHeader(hdr string) (start, end, total int64, err error) {
	const prefix = "bytes "
	if !strings.HasPrefix(hdr, prefix) {
		return 0, 0, 0, fmt.Errorf("missing bytes prefix")
	}
	rest := strings.TrimPrefix(hdr, prefix)
	slashIdx := strings.IndexByte(rest, '/')
	if slashIdx < 0 {
		return 0, 0, 0, fmt.Errorf("missing '/'")
	}
	rangePart := rest[:slashIdx]
	totalPart := rest[slashIdx+1:]

	dashIdx := strings.IndexByte(rangePart, '-')
	if dashIdx < 0 {
		return 0, 0, 0, fmt.Errorf("missing '-'")
	}
	start, err = strconv.ParseInt(rangePart[:dashIdx], 10, 64)
	if err != nil {
		return 0, 0, 0, err
	}
	end, err = strconv.ParseInt(rangePart[dashIdx+1:], 10, 64)
	if err != nil {
		return 0, 0, 0, err
	}
	if totalPart == "*" {
		total = -1
	} else {
		total, err = strconv.ParseInt(totalPart, 10, 64)
		if err != nil {
			return 0, 0, 0, err
		}
	}
	return start, end, total, nil
}
