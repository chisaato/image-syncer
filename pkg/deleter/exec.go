package deleter

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
)

const execDriverName = "exec"

type execDeleter struct {
	command string
}

func init() {
	Register(execDriverName, func(cfg Config) (TagDeleter, error) {
		cmd := strings.TrimSpace(cfg.Extra["command"])
		if cmd == "" {
			return nil, fmt.Errorf("%s deleter requires non-empty deleter_config.command", execDriverName)
		}
		return &execDeleter{command: cmd}, nil
	})
}

func (d *execDeleter) Name() string {
	return execDriverName
}

func (d *execDeleter) DeleteTag(ctx context.Context, registry, repository, tag string) error {
	cmd := exec.CommandContext(ctx, "sh", "-c", d.command)
	cmd.Env = append(os.Environ(),
		"DELETE_REGISTRY="+registry,
		"DELETE_REPOSITORY="+repository,
		"DELETE_TAG="+tag,
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("exec deleter failed for %s/%s:%s: %w (output: %s)",
			registry, repository, tag, err, strings.TrimSpace(string(out)))
	}
	return nil
}
