package task

import (
	"context"
	"fmt"

	"github.com/AliyunContainerService/image-syncer/pkg/concurrent"
	"github.com/AliyunContainerService/image-syncer/pkg/sync"
	"github.com/AliyunContainerService/image-syncer/pkg/utils"
	"github.com/opencontainers/go-digest"
)

// ManifestTask syncs a manifest from source to destination.
type ManifestTask struct {
	source      *sync.ImageSource
	destination *sync.ImageDestination

	// primary refers to the parent manifest list / OCI index task, if any.
	primary Task

	counter *concurrent.Counter

	bytes      []byte
	digest     *digest.Digest
	onComplete func()
}

func NewManifestTask(manifestListTask Task, source *sync.ImageSource, destination *sync.ImageDestination,
	counter *concurrent.Counter, bytes []byte, digest *digest.Digest) *ManifestTask {
	return &ManifestTask{
		primary:     manifestListTask,
		source:      source,
		destination: destination,
		counter:     counter,
		bytes:       bytes,
		digest:      digest,
	}
}

func (m *ManifestTask) Run(ctx context.Context) ([]Task, string, error) {
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}

	var resultMsg string

	if err := m.destination.PushManifest(m.bytes, m.digest); err != nil {
		return nil, resultMsg, fmt.Errorf("failed to put manifest: %w", err)
	}

	if m.onComplete != nil {
		m.onComplete()
	}

	if m.primary == nil {
		return nil, resultMsg, nil
	}

	if m.primary.ReleaseOnce() {
		resultMsg = "start to sync manifest list"
		return []Task{m.primary}, resultMsg, nil
	}
	return nil, resultMsg, nil
}

func (m *ManifestTask) GetPrimary() Task {
	return m.primary
}

func (m *ManifestTask) Runnable() bool {
	if m.counter == nil {
		return true
	}
	count, _ := m.counter.Value()
	return count == 0
}

func (m *ManifestTask) ReleaseOnce() bool {
	if m.counter == nil {
		return true
	}
	count, _ := m.counter.Decrease()
	return count == 0
}

func (m *ManifestTask) GetSource() *sync.ImageSource {
	return m.source
}

func (m *ManifestTask) GetDestination() *sync.ImageDestination {
	return m.destination
}

func (m *ManifestTask) String() string {
	var srcTagOrDigest, dstTagOrDigest string
	if m.primary == nil {
		srcTagOrDigest = m.GetSource().GetTagOrDigest()
		dstTagOrDigest = m.GetDestination().GetTagOrDigest()
	} else if m.digest != nil {
		srcTagOrDigest = m.digest.String()
		dstTagOrDigest = m.digest.String()
	}

	return fmt.Sprintf("synchronizing manifest from %s/%s%s to %s/%s%s",
		m.GetSource().GetRegistry(), m.GetSource().GetRepository(), utils.AttachConnectorToTagOrDigest(srcTagOrDigest),
		m.GetDestination().GetRegistry(), m.GetDestination().GetRepository(), utils.AttachConnectorToTagOrDigest(dstTagOrDigest))
}

func (m *ManifestTask) Type() Type {
	return ManifestType
}
