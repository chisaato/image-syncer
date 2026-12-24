package deleter

import (
	"context"
	"fmt"

	"go.podman.io/image/v5/docker"
	imgtypes "go.podman.io/image/v5/types"
)

type registryV2Deleter struct {
	cfg Config
}

func init() {
	Register(DefaultDriverName, func(cfg Config) (TagDeleter, error) {
		return &registryV2Deleter{cfg: cfg}, nil
	})
}

func (d *registryV2Deleter) Name() string {
	return DefaultDriverName
}

func (d *registryV2Deleter) DeleteTag(ctx context.Context, registry, repository, tag string) error {
	ref, err := docker.ParseReference(fmt.Sprintf("//%s/%s:%s", registry, repository, tag))
	if err != nil {
		return fmt.Errorf("parse delete reference %s/%s:%s: %w", registry, repository, tag, err)
	}

	sysCtx := &imgtypes.SystemContext{
		DockerInsecureSkipTLSVerify: imgtypes.NewOptionalBool(d.cfg.Insecure),
	}
	if d.cfg.Username != "" && d.cfg.Password != "" {
		sysCtx.DockerAuthConfig = &imgtypes.DockerAuthConfig{
			Username: d.cfg.Username,
			Password: d.cfg.Password,
		}
	}

	if err := ref.DeleteImage(ctx, sysCtx); err != nil {
		return fmt.Errorf("registry-v2 delete %s/%s:%s: %w", registry, repository, tag, err)
	}
	return nil
}
