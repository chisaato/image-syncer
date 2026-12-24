package deleter

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
)

// DefaultDriverName is used when no explicit deleter driver is configured.
const DefaultDriverName = "registry-v2"

// Config provides driver-agnostic parameters needed to construct a TagDeleter.
type Config struct {
	Registry string
	Username string
	Password string
	Insecure bool
	Extra    map[string]string
}

// TagDeleter deletes a single tag from a destination repository.
type TagDeleter interface {
	Name() string
	DeleteTag(ctx context.Context, registry, repository, tag string) error
}

// Factory constructs a TagDeleter from Config.
type Factory func(cfg Config) (TagDeleter, error)

var (
	registryMu sync.RWMutex
	drivers    = make(map[string]Factory)
)

// Register registers a named TagDeleter driver factory.
func Register(name string, factory Factory) {
	registryMu.Lock()
	defer registryMu.Unlock()
	key := strings.ToLower(strings.TrimSpace(name))
	if key == "" {
		panic("deleter: empty driver name")
	}
	if factory == nil {
		panic("deleter: nil factory for driver " + key)
	}
	drivers[key] = factory
}

// New instantiates the named TagDeleter driver (defaulting to registry-v2 when name is empty).
func New(name string, cfg Config) (TagDeleter, error) {
	key := strings.ToLower(strings.TrimSpace(name))
	if key == "" {
		key = DefaultDriverName
	}

	registryMu.RLock()
	factory, ok := drivers[key]
	registryMu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("unknown tag deleter driver %q (available: %s)", key, strings.Join(Drivers(), ", "))
	}
	return factory(cfg)
}

// Drivers returns the sorted list of registered driver names.
func Drivers() []string {
	registryMu.RLock()
	defer registryMu.RUnlock()
	out := make([]string, 0, len(drivers))
	for k := range drivers {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
