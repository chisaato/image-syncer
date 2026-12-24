package sync

import (
	"context"
	"fmt"
	"io"
	gosync "sync"
	"sync/atomic"
	"time"

	"github.com/docker/go-units"
	"github.com/sirupsen/logrus"
)

// StallError indicates a transfer made no byte progress for the configured stall timeout.
type StallError struct {
	Stage       string
	Label       string
	Transferred int64
	Total       int64
	StalledFor  time.Duration
}

func (e *StallError) Error() string {
	return fmt.Sprintf("%s %s stalled for %s after %s/%s",
		e.Stage, e.Label, e.StalledFor.Round(time.Second),
		units.HumanSize(float64(e.Transferred)), formatTotalSize(e.Total))
}

// ProgressConfig configures periodic progress logging and stall detection for a transfer stream.
type ProgressConfig struct {
	Stage            string
	Label            string
	Total            int64
	ProgressInterval time.Duration
	StallTimeout     time.Duration
	Logger           *logrus.Logger
	OnStall          func(err *StallError)
}

// ProgressReader wraps an io.Reader to report periodic throughput and detect zero-progress stalls.
type ProgressReader struct {
	r      io.Reader
	cfg    ProgressConfig
	start  time.Time
	stopCh chan struct{}

	transferred  atomic.Int64
	lastProgress atomic.Int64 // unix nanos

	stalledMu gosync.Mutex
	stallErr  *StallError

	stopOnce gosync.Once
}

// NewProgressReader wraps r with progress reporting and optional stall detection.
// Always call Stop() when the transfer completes to release the monitor goroutine.
func NewProgressReader(ctx context.Context, r io.Reader, cfg ProgressConfig) *ProgressReader {
	now := time.Now()
	pr := &ProgressReader{
		r:      r,
		cfg:    cfg,
		start:  now,
		stopCh: make(chan struct{}),
	}
	pr.lastProgress.Store(now.UnixNano())

	if cfg.ProgressInterval > 0 || cfg.StallTimeout > 0 {
		go pr.monitor(ctx)
	}
	return pr
}

// Read implements io.Reader and updates byte progress counters.
func (p *ProgressReader) Read(buf []byte) (int, error) {
	n, err := p.r.Read(buf)
	if n > 0 {
		p.transferred.Add(int64(n))
		p.lastProgress.Store(time.Now().UnixNano())
	}
	if err != nil {
		if stallErr := p.StallErr(); stallErr != nil {
			return n, stallErr
		}
	}
	return n, err
}

// Transferred returns the total bytes read so far.
func (p *ProgressReader) Transferred() int64 {
	return p.transferred.Load()
}

// Elapsed returns the duration since the ProgressReader was created.
func (p *ProgressReader) Elapsed() time.Duration {
	return time.Since(p.start)
}

// StallErr returns the StallError if stall detection fired, or nil otherwise.
func (p *ProgressReader) StallErr() *StallError {
	p.stalledMu.Lock()
	defer p.stalledMu.Unlock()
	return p.stallErr
}

// Stop terminates the background monitor goroutine. Safe to call multiple times.
func (p *ProgressReader) Stop() {
	p.stopOnce.Do(func() {
		close(p.stopCh)
	})
}

func (p *ProgressReader) monitor(ctx context.Context) {
	checkInterval := p.computeCheckInterval()
	ticker := time.NewTicker(checkInterval)
	defer ticker.Stop()

	lastReportTime := p.start
	var lastReportBytes int64

	for {
		select {
		case <-p.stopCh:
			return
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			currentBytes := p.transferred.Load()

			if p.cfg.StallTimeout > 0 {
				lastProg := time.Unix(0, p.lastProgress.Load())
				stalledFor := now.Sub(lastProg)
				if stalledFor >= p.cfg.StallTimeout {
					sErr := &StallError{
						Stage:       p.cfg.Stage,
						Label:       p.cfg.Label,
						Transferred: currentBytes,
						Total:       p.cfg.Total,
						StalledFor:  stalledFor,
					}
					p.stalledMu.Lock()
					p.stallErr = sErr
					p.stalledMu.Unlock()

					if p.cfg.Logger != nil {
						p.cfg.Logger.Warnf("Transfer stalled: %v", sErr)
					}
					if p.cfg.OnStall != nil {
						p.cfg.OnStall(sErr)
					}
					return
				}
			}

			if p.cfg.ProgressInterval > 0 && now.Sub(lastReportTime) >= p.cfg.ProgressInterval {
				deltaBytes := currentBytes - lastReportBytes
				deltaSec := now.Sub(lastReportTime).Seconds()
				totalSec := now.Sub(p.start).Seconds()

				instRate := float64(0)
				if deltaSec > 0 {
					instRate = float64(deltaBytes) / deltaSec
				}
				avgRate := float64(0)
				if totalSec > 0 {
					avgRate = float64(currentBytes) / totalSec
				}

				if p.cfg.Logger != nil {
					p.cfg.Logger.Infof("Progress [%s] %s: %s/%s (%s), speed=%s/s, avg=%s/s, elapsed=%s",
						p.cfg.Stage,
						p.cfg.Label,
						units.HumanSize(float64(currentBytes)),
						formatTotalSize(p.cfg.Total),
						formatPercent(currentBytes, p.cfg.Total),
						units.HumanSize(instRate),
						units.HumanSize(avgRate),
						now.Sub(p.start).Round(time.Second),
					)
				}

				lastReportTime = now
				lastReportBytes = currentBytes
			}
		}
	}
}

func (p *ProgressReader) computeCheckInterval() time.Duration {
	var interval time.Duration
	if p.cfg.ProgressInterval > 0 {
		interval = p.cfg.ProgressInterval
	}
	if p.cfg.StallTimeout > 0 {
		stallCheck := p.cfg.StallTimeout / 4
		if stallCheck < 50*time.Millisecond {
			stallCheck = 50 * time.Millisecond
		}
		if stallCheck > 5*time.Second {
			stallCheck = 5 * time.Second
		}
		if interval == 0 || stallCheck < interval {
			interval = stallCheck
		}
	}
	if interval <= 0 {
		return time.Second
	}
	return interval
}

func formatTotalSize(total int64) string {
	if total < 0 {
		return "unknown"
	}
	return units.HumanSize(float64(total))
}

func formatPercent(transferred, total int64) string {
	if total <= 0 {
		return "?"
	}
	pct := float64(transferred) * 100 / float64(total)
	if pct > 100 {
		pct = 100
	}
	return fmt.Sprintf("%.1f%%", pct)
}

// FormatSpeed formats a byte count over a duration as a human-readable rate string.
func FormatSpeed(bytes int64, d time.Duration) string {
	sec := d.Seconds()
	if sec <= 0 {
		return "0B/s"
	}
	return units.HumanSize(float64(bytes)/sec) + "/s"
}
