package client

import (
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
)

func TestTaskTracker_SnapshotAndStages(t *testing.T) {
	tr := newTaskTracker()

	h1 := tr.start("blob-1")
	time.Sleep(15 * time.Millisecond)
	h2 := tr.start("blob-2")
	h1.SetStage("upload-blob(1/3)")
	h2.SetStage("download-blob")

	count, summary := tr.snapshot(5)
	if count != 2 {
		t.Fatalf("expected 2 in-flight tasks, got %d", count)
	}
	if !strings.Contains(summary, "blob-1 [stage=upload-blob(1/3)") {
		t.Fatalf("expected blob-1 with stage in summary, got %q", summary)
	}
	if strings.Index(summary, "blob-1") > strings.Index(summary, "blob-2") {
		t.Fatalf("expected oldest task blob-1 first, got %q", summary)
	}

	h1.Done()
	count, summary = tr.snapshot(5)
	if count != 1 || strings.Contains(summary, "blob-1") {
		t.Fatalf("expected blob-1 removed after Done, got count=%d summary=%q", count, summary)
	}
	h2.Done()
}

func TestNewFileLoggerWithLevel(t *testing.T) {
	logger, err := NewFileLoggerWithLevel("", "debug")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if logger.GetLevel() != logrus.DebugLevel {
		t.Fatalf("expected debug level, got %v", logger.GetLevel())
	}
	if logrus.StandardLogger().GetLevel() != logrus.DebugLevel {
		t.Fatalf("expected standard logger synced to debug level, got %v", logrus.StandardLogger().GetLevel())
	}

	if _, err := NewFileLoggerWithLevel("", "not-a-level"); err == nil {
		t.Fatalf("expected error for invalid log level")
	}

	// Restore default info level for subsequent tests.
	_, _ = NewFileLoggerWithLevel("", "info")
}
