package client

import (
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/sirupsen/logrus"
)

const (
	logTimestampFormat = "2006-01-02 15:04:05"
)

// NewFileLogger creates a log file (or stderr) logger at InfoLevel.
func NewFileLogger(path string) *logrus.Logger {
	logger, _ := NewFileLoggerWithLevel(path, "info")
	return logger
}

// NewFileLoggerWithLevel creates a logger with the requested level and synchronizes
// logrus.StandardLogger() so underlying library logs (e.g. containers/image) respect
// the same level, formatter, and output destination.
func NewFileLoggerWithLevel(path string, levelStr string) (*logrus.Logger, error) {
	level := logrus.InfoLevel
	if strings.TrimSpace(levelStr) != "" {
		parsed, err := logrus.ParseLevel(strings.TrimSpace(levelStr))
		if err != nil {
			return nil, fmt.Errorf("invalid log level %q: %w", levelStr, err)
		}
		level = parsed
	}

	logger := logrus.New()
	logger.SetLevel(level)

	// disable color when writing to a log file
	if len(path) != 0 {
		_ = os.Setenv("NO_COLOR", "true")
	}

	formatter := &logrus.TextFormatter{
		FullTimestamp:   true,
		TimestampFormat: logTimestampFormat,
	}
	logger.Formatter = formatter

	var out io.Writer = os.Stderr
	if len(path) != 0 {
		if file, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0666); err == nil {
			out = file
		} else {
			logger.Warnf("Failed to log to file %s (%v), using default stderr", path, err)
		}
	}
	logger.SetOutput(out)

	// Bridge logrus standard logger used by go.podman.io/image/v5.
	std := logrus.StandardLogger()
	std.SetLevel(level)
	std.SetFormatter(formatter)
	std.SetOutput(out)

	return logger, nil
}
