package sync

import (
	gosync "sync"

	"golang.org/x/sync/singleflight"
)

// BlobDeduplicator deduplicates concurrent and repeated blob uploads to the same destination repository.
type BlobDeduplicator struct {
	group singleflight.Group

	mu     gosync.RWMutex
	synced map[string]struct{}
}

// NewBlobDeduplicator creates a BlobDeduplicator instance.
func NewBlobDeduplicator() *BlobDeduplicator {
	return &BlobDeduplicator{
		synced: make(map[string]struct{}),
	}
}

// Do executes fn at most once concurrently per key and skips execution if key already succeeded.
// The returned skipped value is true when the blob was already known to be synced or handled by
// an existing in-flight upload (not freshly uploaded by the caller).
func (d *BlobDeduplicator) Do(key string, fn func() (skipped bool, err error)) (bool, error) {
	if d == nil {
		return fn()
	}

	d.mu.RLock()
	_, ok := d.synced[key]
	d.mu.RUnlock()
	if ok {
		return true, nil
	}

	ch := d.group.DoChan(key, func() (interface{}, error) {
		// Double-check after winning the singleflight slot.
		d.mu.RLock()
		_, already := d.synced[key]
		d.mu.RUnlock()
		if already {
			return true, nil
		}

		skipped, err := fn()
		if err != nil {
			return false, err
		}

		d.mu.Lock()
		d.synced[key] = struct{}{}
		d.mu.Unlock()

		return skipped, nil
	})

	res := <-ch
	if res.Err != nil {
		return false, res.Err
	}
	skipped, _ := res.Val.(bool)
	return skipped, nil
}
