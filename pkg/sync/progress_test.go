package sync

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
)

func TestProgressReader_NormalRead(t *testing.T) {
	payload := bytes.Repeat([]byte("x"), 4096)
	logger := logrus.New()
	logger.SetOutput(io.Discard)

	pr := NewProgressReader(context.Background(), bytes.NewReader(payload), ProgressConfig{
		Stage:            "download",
		Label:            "sha256:1234567890ab",
		Total:            int64(len(payload)),
		ProgressInterval: 50 * time.Millisecond,
		StallTimeout:     time.Second,
		Logger:           logger,
	})
	defer pr.Stop()

	got, err := io.ReadAll(pr)
	if err != nil {
		t.Fatalf("ReadAll failed: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("payload mismatch")
	}
	if pr.Transferred() != int64(len(payload)) {
		t.Fatalf("expected transferred=%d, got %d", len(payload), pr.Transferred())
	}
	if pr.StallErr() != nil {
		t.Fatalf("unexpected stall error: %v", pr.StallErr())
	}
}

func TestProgressReader_StallDetection(t *testing.T) {
	prPipe, pwPipe := io.Pipe()
	defer pwPipe.Close()

	logger := logrus.New()
	logger.SetOutput(io.Discard)

	var onStallCalled atomic.Bool
	pr := NewProgressReader(context.Background(), prPipe, ProgressConfig{
		Stage:        "upload#1",
		Label:        "sha256:abcdef123456",
		Total:        1024,
		StallTimeout: 120 * time.Millisecond,
		Logger:       logger,
		OnStall: func(_ *StallError) {
			onStallCalled.Store(true)
			_ = prPipe.CloseWithError(errors.New("aborted on stall"))
		},
	})
	defer pr.Stop()

	buf := make([]byte, 64)
	_, err := pr.Read(buf)
	if err == nil {
		t.Fatalf("expected error after stall, got nil")
	}
	if !onStallCalled.Load() {
		t.Fatalf("expected OnStall callback to be invoked")
	}
	var sErr *StallError
	if !errors.As(err, &sErr) {
		t.Fatalf("expected *StallError, got %T: %v", err, err)
	}
}
