package sync

import (
	"errors"
	gosync "sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBlobDeduplicator_SingleflightAndErrorDoesNotPoison(t *testing.T) {
	d := NewBlobDeduplicator()

	var calls atomic.Int32
	var wg gosync.WaitGroup
	results := make([]bool, 8)
	errs := make([]error, 8)

	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			skipped, err := d.Do("reg/repo@sha256:abc", func() (bool, error) {
				calls.Add(1)
				time.Sleep(20 * time.Millisecond)
				return false, nil
			})
			results[idx] = skipped
			errs[idx] = err
		}(i)
	}
	wg.Wait()

	assert.Equal(t, int32(1), calls.Load())
	for i := 0; i < 8; i++ {
		require.NoError(t, errs[i])
		assert.False(t, results[i])
	}

	// Subsequent call hits fast-path without invoking fn.
	skipped, err := d.Do("reg/repo@sha256:abc", func() (bool, error) {
		calls.Add(1)
		return false, nil
	})
	require.NoError(t, err)
	assert.True(t, skipped)
	assert.Equal(t, int32(1), calls.Load())

	// Failure must not poison the synced map.
	_, err = d.Do("reg/repo@sha256:fail", func() (bool, error) {
		return false, errors.New("transient error")
	})
	require.Error(t, err)

	var retryCalls atomic.Int32
	skipped, err = d.Do("reg/repo@sha256:fail", func() (bool, error) {
		retryCalls.Add(1)
		return false, nil
	})
	require.NoError(t, err)
	assert.False(t, skipped)
	assert.Equal(t, int32(1), retryCalls.Load())
}
