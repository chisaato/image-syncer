package cache

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

const CurrentVersion = 1

// Mode controls how cached sync records are validated before skipping an image.
type Mode string

const (
	// ModeDigest verifies the source manifest digest via a lightweight HEAD request (within CacheTTL if set).
	ModeDigest Mode = "digest"
	// ModeTTL skips immediately without any network request if SyncedAt is within CacheTTL.
	ModeTTL Mode = "ttl"
)

// ParseMode validates and normalizes a cache mode string.
func ParseMode(mode string) (Mode, error) {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "", string(ModeDigest):
		return ModeDigest, nil
	case string(ModeTTL):
		return ModeTTL, nil
	default:
		return "", fmt.Errorf("invalid cache mode %q, expected one of: digest, ttl", mode)
	}
}

// Entry stores the last successfully synchronized state for a sync rule target.
type Entry struct {
	SourceDigest string    `json:"source_digest"`
	DestDigest   string    `json:"dest_digest,omitempty"`
	MediaType    string    `json:"media_type,omitempty"`
	SyncedAt     time.Time `json:"synced_at"`
}

// File represents the on-disk JSON schema of the persistent sync cache.
type File struct {
	Version int              `json:"version"`
	Entries map[string]Entry `json:"entries"`
}

// SyncCache is a thread-safe persistent cache of synchronized image digests and timestamps.
type SyncCache struct {
	mu      sync.RWMutex
	entries map[string]Entry
	dirty   bool
}

// New creates an empty in-memory SyncCache.
func New() *SyncCache {
	return &SyncCache{
		entries: make(map[string]Entry),
	}
}

// Key builds a deterministic cache key incorporating source/destination and filter/attestation parameters.
func Key(srcURL, dstURL string, osFilter, archFilter []string, attMode string) string {
	osCopy := append([]string(nil), osFilter...)
	archCopy := append([]string(nil), archFilter...)
	sort.Strings(osCopy)
	sort.Strings(archCopy)
	return fmt.Sprintf("%s->%s|os=%s|arch=%s|att=%s",
		srcURL, dstURL, strings.Join(osCopy, ","), strings.Join(archCopy, ","), attMode)
}

// Load reads a cache file from path. If the file does not exist, an empty cache and nil error are returned.
// If the file is corrupted or unreadable JSON, an empty cache and a non-nil warning error are returned.
func Load(path string) (*SyncCache, error) {
	if path == "" {
		return New(), nil
	}

	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return New(), nil
		}
		return New(), fmt.Errorf("read cache file %s: %w", path, err)
	}

	if len(strings.TrimSpace(string(data))) == 0 {
		return New(), nil
	}

	var f File
	if err := json.Unmarshal(data, &f); err != nil {
		return New(), fmt.Errorf("parse cache file %s: %w", path, err)
	}

	entries := f.Entries
	if entries == nil {
		entries = make(map[string]Entry)
	}

	return &SyncCache{
		entries: entries,
	}, nil
}

// Get retrieves a cached entry by key.
func (c *SyncCache) Get(key string) (Entry, bool) {
	if c == nil {
		return Entry{}, false
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	e, ok := c.entries[key]
	return e, ok
}

// Set stores or updates a cache entry and marks the cache dirty.
func (c *SyncCache) Set(key string, entry Entry) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries[key] = entry
	c.dirty = true
}

// DeleteByDestination removes all cache entries whose destination URL matches dstURL.
func (c *SyncCache) DeleteByDestination(dstURL string) int {
	if c == nil || dstURL == "" {
		return 0
	}
	needle := "->" + dstURL + "|"
	c.mu.Lock()
	defer c.mu.Unlock()
	removed := 0
	for k := range c.entries {
		if strings.Contains(k, needle) {
			delete(c.entries, k)
			removed++
		}
	}
	if removed > 0 {
		c.dirty = true
	}
	return removed
}

// Len returns the number of entries in the cache.
func (c *SyncCache) Len() int {
	if c == nil {
		return 0
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.entries)
}

// Save atomically persists the cache to path if it has been modified.
func (c *SyncCache) Save(path string) error {
	if c == nil || path == "" {
		return nil
	}

	c.mu.RLock()
	if !c.dirty {
		c.mu.RUnlock()
		return nil
	}

	snapshot := File{
		Version: CurrentVersion,
		Entries: make(map[string]Entry, len(c.entries)),
	}
	for k, v := range c.entries {
		snapshot.Entries[k] = v
	}
	c.mu.RUnlock()

	dir := filepath.Dir(path)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0755); err != nil {
			return fmt.Errorf("create cache dir %s: %w", dir, err)
		}
	}

	data, err := json.MarshalIndent(snapshot, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal cache: %w", err)
	}
	data = append(data, '\n')

	tmpPath := path + ".tmp"
	if err := os.WriteFile(tmpPath, data, 0644); err != nil {
		return fmt.Errorf("write temp cache file %s: %w", tmpPath, err)
	}

	if err := os.Rename(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("rename cache file %s: %w", path, err)
	}

	c.mu.Lock()
	c.dirty = false
	c.mu.Unlock()

	return nil
}
