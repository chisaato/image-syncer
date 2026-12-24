package client

import (
	"context"
	"fmt"
	"sort"

	"github.com/AliyunContainerService/image-syncer/pkg/deleter"
	"github.com/AliyunContainerService/image-syncer/pkg/sync"
	"github.com/AliyunContainerService/image-syncer/pkg/utils"
	"github.com/AliyunContainerService/image-syncer/pkg/utils/types"
)

type destPrunePlan struct {
	registry string
	repo     string
	prune    bool
	wantTags map[string]struct{}
	blocked  bool
}

type tagLister func(ctx context.Context, registry, repo string) ([]string, error)
type deleterFactory func(repoKey string, auth types.Auth) (deleter.TagDeleter, error)

func (c *Client) listRepoTags(ctx context.Context, registry, repo string) ([]string, error) {
	auth, _ := c.config.GetAuth(registry + "/" + repo)
	src, err := sync.NewLazyImageSource(ctx, registry, repo, "", auth.Username, auth.Password, auth.Insecure, c.blobCache)
	if err != nil {
		return nil, fmt.Errorf("create repo source %s/%s: %w", registry, repo, err)
	}
	src.SetRegistriesConf(c.transferOpts.RegistriesConf, c.transferOpts.RegistriesConfDir)
	defer src.Close()
	return src.GetSourceRepoTags()
}

func parseSingleRepoURL(raw string) (*utils.RepoURL, error) {
	urls, err := utils.GenerateRepoURLs(raw, func(_, _ string) ([]string, error) {
		return []string{""}, nil
	})
	if err != nil {
		return nil, err
	}
	if len(urls) == 0 {
		return nil, fmt.Errorf("no repo url parsed from %q", raw)
	}
	return urls[0], nil
}

func (c *Client) newTagDeleter(repoKey string, auth types.Auth) (deleter.TagDeleter, error) {
	u, err := parseSingleRepoURL(repoKey)
	if err != nil {
		return nil, err
	}
	return deleter.New(auth.Deleter, deleter.Config{
		Registry: u.GetRegistry(),
		Username: auth.Username,
		Password: auth.Password,
		Insecure: auth.Insecure,
		Extra:    auth.DeleterConfig,
	})
}

// runPruneAndDryRun executes Phase 0 (prune-before-sync) for rules with Prune=true,
// and prints the planned sync/prune actions when DryRun=true.
func (c *Client) runPruneAndDryRun(ctx context.Context, rules []types.SyncRule) error {
	return c.executePruneAndDryRun(ctx, rules, c.listRepoTags, c.newTagDeleter)
}

func (c *Client) executePruneAndDryRun(
	ctx context.Context,
	rules []types.SyncRule,
	listTags tagLister,
	makeDeleter deleterFactory,
) error {
	hasPrune := false
	for _, r := range rules {
		if r.Prune {
			hasPrune = true
			break
		}
	}
	if !hasPrune && !c.dryRun {
		return nil
	}

	// 按目标仓库聚合：多条规则指向同一目标仓库时合并 wantTags 并集，绝不误删另一条规则的 tag。
	plans := make(map[string]*destPrunePlan)
	sourceTagCache := make(map[string][]string)
	sourceErrCache := make(map[string]error)

	for _, rule := range rules {
		srcURL, err := parseSingleRepoURL(rule.Source)
		if err != nil {
			return fmt.Errorf("parse source %s: %w", rule.Source, err)
		}
		dstURL, err := parseSingleRepoURL(rule.Target)
		if err != nil {
			return fmt.Errorf("parse target %s: %w", rule.Target, err)
		}

		dstKey := dstURL.GetURLWithoutTagOrDigest()
		plan, ok := plans[dstKey]
		if !ok {
			plan = &destPrunePlan{
				registry: dstURL.GetRegistry(),
				repo:     dstURL.GetRepo(),
				wantTags: make(map[string]struct{}),
			}
			plans[dstKey] = plan
		}
		if rule.Prune {
			plan.prune = true
		}

		srcTag := ""
		if !srcURL.HasDigest() {
			srcTag = srcURL.GetTagOrDigest()
		}
		dstTag := ""
		if !dstURL.HasDigest() {
			dstTag = dstURL.GetTagOrDigest()
		}

		// 若源明确指定了单个 tag，直接记录；否则列举源仓库 tag 并按规则过滤。
		if srcTag != "" {
			targetTag := srcTag
			if dstTag != "" {
				targetTag = dstTag
			}
			if rule.MatchTag(srcTag) {
				plan.wantTags[targetTag] = struct{}{}
				if c.dryRun {
					c.logger.Infof("[DRY-RUN] Would sync %s -> %s:%s", rule.Source, dstKey, targetTag)
				}
			}
			continue
		}

		srcKey := srcURL.GetURLWithoutTagOrDigest()
		tags, cached := sourceTagCache[srcKey]
		srcErr := sourceErrCache[srcKey]
		if !cached && srcErr == nil {
			tags, srcErr = listTags(ctx, srcURL.GetRegistry(), srcURL.GetRepo())
			if srcErr != nil {
				sourceErrCache[srcKey] = srcErr
			} else {
				sourceTagCache[srcKey] = tags
			}
		}
		if srcErr != nil {
			c.logger.Errorf("Prune safeguard: failed to list source tags for %s (%v); skipping prune for %s",
				srcKey, srcErr, dstKey)
			plan.blocked = true
			continue
		}

		matchedCount := 0
		for _, tag := range tags {
			if !rule.MatchTag(tag) {
				continue
			}
			matchedCount++
			targetTag := tag
			if dstTag != "" {
				targetTag = dstTag
			}
			plan.wantTags[targetTag] = struct{}{}
		}
		if c.dryRun {
			c.logger.Infof("[DRY-RUN] Rule %s -> %s matched %d/%d source tag(s) (prune=%v)",
				rule.Source, rule.Target, matchedCount, len(tags), rule.Prune)
		}
	}

	// 按目标仓库名排序，日志输出稳定可读。
	dstKeys := make([]string, 0, len(plans))
	for k := range plans {
		dstKeys = append(dstKeys, k)
	}
	sort.Strings(dstKeys)

	for _, dstKey := range dstKeys {
		plan := plans[dstKey]
		if !plan.prune {
			continue
		}
		if plan.blocked {
			c.logger.Warnf("Skipping prune for %s because one or more source tag listings failed.", dstKey)
			continue
		}

		dstTags, err := listTags(ctx, plan.registry, plan.repo)
		if err != nil {
			c.logger.Errorf("Failed to list destination tags for %s (%v); skipping prune.", dstKey, err)
			continue
		}

		var toDelete []string
		for _, tag := range dstTags {
			if _, keep := plan.wantTags[tag]; !keep {
				toDelete = append(toDelete, tag)
			}
		}
		sort.Strings(toDelete)

		if len(toDelete) == 0 {
			c.logger.Infof("Prune %s: 0 obsolete tags (destination has %d, wanted %d).",
				dstKey, len(dstTags), len(plan.wantTags))
			continue
		}

		auth, _ := c.config.GetAuth(dstKey)
		driverName := auth.Deleter
		if driverName == "" {
			driverName = deleter.DefaultDriverName
		}

		if c.dryRun {
			for _, tag := range toDelete {
				c.logger.Infof("[DRY-RUN] Would prune %s:%s (driver=%s)", dstKey, tag, driverName)
			}
			continue
		}

		del, err := makeDeleter(dstKey, auth)
		if err != nil {
			c.logger.Errorf("Failed to initialize deleter %q for %s: %v", driverName, dstKey, err)
			continue
		}

		c.logger.Infof("Prune %s: deleting %d obsolete tag(s) via driver=%s (destination has %d, wanted %d).",
			dstKey, len(toDelete), del.Name(), len(dstTags), len(plan.wantTags))

		deleted := 0
		for _, tag := range toDelete {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := del.DeleteTag(ctx, plan.registry, plan.repo, tag); err != nil {
				c.logger.Errorf("Failed to prune %s:%s via %s: %v", dstKey, tag, del.Name(), err)
				continue
			}
			deleted++
			c.syncCache.DeleteByDestination(dstKey + ":" + tag)
			c.logger.Infof("Pruned %s:%s via %s", dstKey, tag, del.Name())
		}
		c.logger.Infof("Prune %s finished: deleted %d/%d obsolete tag(s).", dstKey, deleted, len(toDelete))
	}

	return nil
}
