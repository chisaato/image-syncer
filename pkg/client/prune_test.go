package client

import (
	"context"
	"errors"
	"reflect"
	"sort"
	"testing"

	"github.com/AliyunContainerService/image-syncer/pkg/cache"
	"github.com/AliyunContainerService/image-syncer/pkg/deleter"
	"github.com/AliyunContainerService/image-syncer/pkg/utils/types"
	"github.com/sirupsen/logrus"
)

type fakeDeleter struct {
	deleted []string
}

func (f *fakeDeleter) Name() string { return "fake" }
func (f *fakeDeleter) DeleteTag(ctx context.Context, registry, repository, tag string) error {
	f.deleted = append(f.deleted, registry+"/"+repository+":"+tag)
	return nil
}

func TestPruneMergesMultipleRulesAndInvalidatesCache(t *testing.T) {
	sc := cache.New()
	sc.Set(cache.Key("ghcr.io/a/app:old", "ccr.ccs.tencentyun.com/ns/app:old", nil, nil, "skip"), cache.Entry{SourceDigest: "sha256:111"})
	sc.Set(cache.Key("ghcr.io/a/app:v2", "ccr.ccs.tencentyun.com/ns/app:v2", nil, nil, "skip"), cache.Entry{SourceDigest: "sha256:222"})

	c := &Client{
		config:    &Config{AuthList: map[string]types.Auth{}},
		logger:    logrus.New(),
		syncCache: sc,
	}

	rules := []types.SyncRule{
		{Source: "ghcr.io/a/app", Target: "ccr.ccs.tencentyun.com/ns/app", Include: []string{"^v2$"}, Prune: true},
		{Source: "ghcr.io/b/extra:keepme", Target: "ccr.ccs.tencentyun.com/ns/app:keepme", Prune: false},
	}
	for i := range rules {
		if err := rules[i].Compile(); err != nil {
			t.Fatal(err)
		}
	}

	lister := func(ctx context.Context, registry, repo string) ([]string, error) {
		switch registry + "/" + repo {
		case "ghcr.io/a/app":
			return []string{"v1", "v2"}, nil
		case "ccr.ccs.tencentyun.com/ns/app":
			return []string{"old", "v1", "v2", "keepme"}, nil
		default:
			return nil, errors.New("unexpected repo")
		}
	}

	fd := &fakeDeleter{}
	err := c.executePruneAndDryRun(context.Background(), rules, lister, func(repoKey string, auth types.Auth) (deleter.TagDeleter, error) {
		return fd, nil
	})
	if err != nil {
		t.Fatalf("executePruneAndDryRun failed: %v", err)
	}

	sort.Strings(fd.deleted)
	want := []string{
		"ccr.ccs.tencentyun.com/ns/app:old",
		"ccr.ccs.tencentyun.com/ns/app:v1",
	}
	if !reflect.DeepEqual(fd.deleted, want) {
		t.Fatalf("deleted=%v, want %v", fd.deleted, want)
	}
	if _, ok := sc.Get(cache.Key("ghcr.io/a/app:old", "ccr.ccs.tencentyun.com/ns/app:old", nil, nil, "skip")); ok {
		t.Fatalf("expected cache entry for pruned tag 'old' to be invalidated")
	}
	if _, ok := sc.Get(cache.Key("ghcr.io/a/app:v2", "ccr.ccs.tencentyun.com/ns/app:v2", nil, nil, "skip")); !ok {
		t.Fatalf("expected cache entry for kept tag 'v2' to remain")
	}
}

func TestPruneSkipsWhenSourceListingFails(t *testing.T) {
	c := &Client{
		config:    &Config{AuthList: map[string]types.Auth{}},
		logger:    logrus.New(),
		syncCache: cache.New(),
	}
	rules := []types.SyncRule{
		{Source: "ghcr.io/a/app", Target: "ccr.ccs.tencentyun.com/ns/app", Prune: true},
	}

	fd := &fakeDeleter{}
	lister := func(ctx context.Context, registry, repo string) ([]string, error) {
		if registry == "ghcr.io" {
			return nil, errors.New("upstream 503")
		}
		return []string{"v1", "v2"}, nil
	}

	if err := c.executePruneAndDryRun(context.Background(), rules, lister, func(repoKey string, auth types.Auth) (deleter.TagDeleter, error) {
		return fd, nil
	}); err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if len(fd.deleted) != 0 {
		t.Fatalf("expected 0 deletions when source listing fails, got %v", fd.deleted)
	}
}

func TestPruneDryRunDoesNotDelete(t *testing.T) {
	c := &Client{
		config:    &Config{AuthList: map[string]types.Auth{}},
		logger:    logrus.New(),
		syncCache: cache.New(),
		dryRun:    true,
	}
	rules := []types.SyncRule{
		{Source: "ghcr.io/a/app", Target: "ccr.ccs.tencentyun.com/ns/app", Prune: true},
	}
	fd := &fakeDeleter{}
	lister := func(ctx context.Context, registry, repo string) ([]string, error) {
		if registry == "ghcr.io" {
			return []string{"v2"}, nil
		}
		return []string{"v1", "v2"}, nil
	}

	if err := c.executePruneAndDryRun(context.Background(), rules, lister, func(repoKey string, auth types.Auth) (deleter.TagDeleter, error) {
		return fd, nil
	}); err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if len(fd.deleted) != 0 {
		t.Fatalf("expected 0 deletions in dry-run, got %v", fd.deleted)
	}
}
