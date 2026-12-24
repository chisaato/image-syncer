package client

import (
	"container/list"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	gosync "sync"
	"time"

	"github.com/AliyunContainerService/image-syncer/pkg/cache"
	"github.com/AliyunContainerService/image-syncer/pkg/concurrent"
	"github.com/AliyunContainerService/image-syncer/pkg/sync"
	"github.com/AliyunContainerService/image-syncer/pkg/task"
	"github.com/AliyunContainerService/image-syncer/pkg/utils/types"
	"github.com/docker/go-units"
	"github.com/fatih/color"
	"github.com/panjf2000/ants/v2"
	"github.com/sirupsen/logrus"
	imgtypes "go.podman.io/image/v5/types"
	"gopkg.in/yaml.v3"
)

// Options configures a synchronization Client.
type Options struct {
	ConfigFile         string
	AuthFile           string
	ImagesFile         string
	LogFile            string
	LogLevel           string
	SuccessImagesFile  string
	OutputImagesFormat string
	ProcNum            int
	BlobProcNum        int
	Retries            int
	UploadRetries      int
	OSFilterList       []string
	ArchFilterList     []string
	AttestationMode    string
	CacheFile          string
	CacheMode          string
	CacheTTL           time.Duration
	ProgressInterval   time.Duration
	HeartbeatInterval  time.Duration
	StallTimeout       time.Duration
	BlobTimeout        time.Duration
	MetaTimeout        time.Duration
	MemBufferLimit     int64
	MemBlobMax         int64
	DiskBufferLimit    int64
	TempDir            string
	PullThreads        int
	PullChunkSize      int64
	RegistriesConf     string
	RegistriesConfDir  string
	ForceUpdate        bool
	DisableExpandEnv   bool
	DryRun             bool
}

// Client describes a synchronization client.
type Client struct {
	scheduler      *taskScheduler
	tracker        *taskTracker
	failedTaskList *concurrent.List
	permanentFails *concurrent.List

	taskCounter       *concurrent.Counter
	failedTaskCounter *concurrent.Counter

	successImagesList                     *concurrent.ImageList
	successImagesFile, outputImagesFormat string

	config *Config

	routineNum int
	retries    int
	logger     *logrus.Logger

	forceUpdate     bool
	dryRun          bool
	attestationMode sync.AttestationMode

	blobCache  imgtypes.BlobInfoCache
	blobDedup  *sync.BlobDeduplicator
	blobSem    chan struct{}
	blobBuffer *sync.BlobBufferPool

	transferOpts      task.TransferOptions
	heartbeatInterval time.Duration
	memBufferLimit    int64
	memBlobMax        int64
	diskBufferLimit   int64

	syncCache *cache.SyncCache
	cacheFile string
	cacheMode cache.Mode
	cacheTTL  time.Duration
}

type taskScheduler struct {
	mu     gosync.Mutex
	cond   *gosync.Cond
	queue  *list.List
	active int
}

func newTaskScheduler() *taskScheduler {
	s := &taskScheduler{
		queue: list.New(),
	}
	s.cond = gosync.NewCond(&s.mu)
	return s
}

func (s *taskScheduler) pushBack(t task.Task) {
	s.mu.Lock()
	s.queue.PushBack(t)
	s.cond.Broadcast()
	s.mu.Unlock()
}

func (s *taskScheduler) pushFrontAll(tasks []task.Task, counter *concurrent.Counter) {
	s.mu.Lock()
	for _, t := range tasks {
		s.queue.PushFront(t)
		counter.IncreaseTotal()
	}
	s.cond.Broadcast()
	s.mu.Unlock()
}

func (s *taskScheduler) workerDone() {
	s.mu.Lock()
	s.active--
	s.cond.Broadcast()
	s.mu.Unlock()
}

// NewSyncClient creates a synchronization client.
func NewSyncClient(opts Options) (*Client, error) {
	logger, err := NewFileLoggerWithLevel(opts.LogFile, opts.LogLevel)
	if err != nil {
		return nil, err
	}

	attMode, err := sync.ParseAttestationMode(opts.AttestationMode)
	if err != nil {
		return nil, err
	}

	cMode, err := cache.ParseMode(opts.CacheMode)
	if err != nil {
		return nil, err
	}

	config, err := NewSyncConfig(opts.ConfigFile, opts.AuthFile, opts.ImagesFile,
		opts.OSFilterList, opts.ArchFilterList, opts.DisableExpandEnv, logger)
	if err != nil {
		return nil, fmt.Errorf("generate config error: %v", err)
	}

	syncCache, cacheErr := cache.Load(opts.CacheFile)
	if cacheErr != nil {
		logger.Warnf("Failed to load sync cache %s (%v), starting with empty cache.", opts.CacheFile, cacheErr)
	}

	procNum := opts.ProcNum
	if procNum <= 0 {
		procNum = 5
	}

	var blobSem chan struct{}
	if opts.BlobProcNum > 0 {
		blobSem = make(chan struct{}, opts.BlobProcNum)
	}

	blobBuffer := sync.NewBlobBufferPool(sync.BlobBufferOptions{
		MemLimit:   opts.MemBufferLimit,
		MemBlobMax: opts.MemBlobMax,
		DiskLimit:  opts.DiskBufferLimit,
		TempDir:    opts.TempDir,
	})

	transferOpts := task.TransferOptions{
		BufferPool:        blobBuffer,
		Logger:            logger,
		ProgressInterval:  opts.ProgressInterval,
		StallTimeout:      opts.StallTimeout,
		BlobTimeout:       opts.BlobTimeout,
		MetaTimeout:       opts.MetaTimeout,
		UploadRetries:     opts.UploadRetries,
		PullThreads:       opts.PullThreads,
		PullChunkSize:     opts.PullChunkSize,
		RegistriesConf:    opts.RegistriesConf,
		RegistriesConfDir: opts.RegistriesConfDir,
	}

	return &Client{
		scheduler:      newTaskScheduler(),
		tracker:        newTaskTracker(),
		failedTaskList: concurrent.NewList(),
		permanentFails: concurrent.NewList(),

		taskCounter:       concurrent.NewCounter(0, 0),
		failedTaskCounter: concurrent.NewCounter(0, 0),

		successImagesList:  concurrent.NewImageList(),
		successImagesFile:  opts.SuccessImagesFile,
		outputImagesFormat: opts.OutputImagesFormat,

		config: config,

		routineNum: procNum,
		retries:    opts.Retries,
		logger:     logger,

		forceUpdate:     opts.ForceUpdate,
		dryRun:          opts.DryRun,
		attestationMode: attMode,

		blobCache:  sync.NewBlobInfoCache(),
		blobDedup:  sync.NewBlobDeduplicator(),
		blobSem:    blobSem,
		blobBuffer: blobBuffer,

		transferOpts:      transferOpts,
		heartbeatInterval: opts.HeartbeatInterval,
		memBufferLimit:    opts.MemBufferLimit,
		memBlobMax:        opts.MemBlobMax,
		diskBufferLimit:   opts.DiskBufferLimit,

		syncCache: syncCache,
		cacheFile: opts.CacheFile,
		cacheMode: cMode,
		cacheTTL:  opts.CacheTTL,
	}, nil
}

// Run executes the synchronization pipeline until completion or context cancellation.
func (c *Client) Run(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	start := time.Now()

	c.logger.Infof("Starting sync: proc=%d blob-proc=%d pull-threads=%d pull-chunk=%s retries=%d upload-retries=%d log-level=%s mem-buffer=%s (max-blob=%s) disk-buffer=%s stall-timeout=%s blob-timeout=%s meta-timeout=%s",
		c.routineNum, cap(c.blobSem), c.transferOpts.PullThreads, units.BytesSize(float64(c.transferOpts.PullChunkSize)),
		c.retries, c.transferOpts.UploadRetries, c.logger.GetLevel(),
		units.BytesSize(float64(c.memBufferLimit)), units.BytesSize(float64(c.memBlobMax)),
		units.BytesSize(float64(c.diskBufferLimit)),
		c.transferOpts.StallTimeout, c.transferOpts.BlobTimeout, c.transferOpts.MetaTimeout)

	hbCtx, cancelHB := context.WithCancel(ctx)
	defer cancelHB()
	if c.heartbeatInterval > 0 {
		go c.runHeartbeat(hbCtx)
	}

	rules, err := types.ParseSyncRules(c.config.ImageList)
	if err != nil {
		return fmt.Errorf("failed to parse image rules: %v", err)
	}

	if err := c.runPruneAndDryRun(ctx, rules); err != nil {
		return fmt.Errorf("prune phase failed: %v", err)
	}
	if c.dryRun {
		c.logger.Infof("Dry-run completed (cost=%s), no images were pruned or synchronized.", time.Since(start).Round(time.Millisecond))
		return nil
	}

	for _, rule := range rules {
		r := rule
		var matcher func(string) bool
		if len(r.Include) > 0 || len(r.Exclude) > 0 {
			matcher = r.MatchTag
		}
		ruleTask, err := task.NewRuleTask(r.Source, r.Target, task.RuleOptions{
			OSFilterList:    c.config.osFilterList,
			ArchFilterList:  c.config.archFilterList,
			AttestationMode: c.attestationMode,
			GetAuthFunc: func(repository string) types.Auth {
				auth, exist := c.config.GetAuth(repository)
				if !exist {
					c.logger.Infof("Auth information not found for %v, access will be anonymous.", repository)
				}
				return auth
			},
			TagMatcher:  matcher,
			ForceUpdate: c.forceUpdate,
			BlobCache:   c.blobCache,
			BlobDedup:   c.blobDedup,
			BlobSem:     c.blobSem,
			Transfer:    c.transferOpts,
			SyncCache:   c.syncCache,
			CacheMode:   c.cacheMode,
			CacheTTL:    c.cacheTTL,
		})
		if err != nil {
			return fmt.Errorf("failed to generate rule task for %s -> %s: %v", r.Source, r.Target, err)
		}

		c.scheduler.pushBack(ruleTask)
		c.taskCounter.IncreaseTotal()
	}

	routinePool, err := ants.NewPoolWithFunc(c.routineNum, func(i interface{}) {
		defer c.scheduler.workerDone()

		tTask, ok := i.(task.Task)
		if !ok {
			c.logger.Errorf("invalid task %v", i)
			return
		}

		handle := c.tracker.start(tTask.String())
		defer handle.Done()
		taskCtx := task.WithStageReporter(ctx, handle)
		taskStart := time.Now()

		c.logger.Debugf("Start %v", tTask.String())

		nextTasks, message, err := tTask.Run(taskCtx)
		taskCost := time.Since(taskStart).Round(time.Millisecond)
		lastStage := handle.Stage()
		count, total := c.taskCounter.Increase()
		finishedNumString := color.New(color.FgGreen).Sprintf("%d", count)
		totalNumString := color.New(color.FgGreen).Sprintf("%d", total)

		if err != nil {
			if isRetryableError(err) && ctx.Err() == nil {
				c.failedTaskList.PushBack(tTask)
				c.failedTaskCounter.IncreaseTotal()
			} else {
				c.permanentFails.PushBack(tTask)
			}
			c.logger.Errorf("Failed to execute %v [stage=%s, cost=%s]: %v. Now %v/%v tasks have been processed.",
				tTask.String(), lastStage, taskCost, err, finishedNumString, totalNumString)
		} else {
			if tTask.Type() == task.ManifestType && tTask.GetPrimary() == nil {
				c.successImagesList.Add(tTask.GetSource().String(), tTask.GetDestination().String())
			}

			if len(message) != 0 {
				c.logger.Infof("Finish %v: %v (cost=%s). Now %v/%v tasks have been processed.", tTask.String(), message,
					taskCost, finishedNumString, totalNumString)
			} else {
				c.logger.Infof("Finish %v (cost=%s). Now %v/%v tasks have been processed.", tTask.String(),
					taskCost, finishedNumString, totalNumString)
			}
		}

		if len(nextTasks) > 0 {
			c.scheduler.pushFrontAll(nextTasks, c.taskCounter)
		}
	})
	if err != nil {
		return fmt.Errorf("failed to create worker pool: %w", err)
	}
	defer routinePool.Release()

	if err = c.handleTasks(ctx, routinePool); err != nil && !errors.Is(err, context.Canceled) {
		c.logger.Errorf("Failed to handle tasks: %v", err)
	}

	for times := 0; times < c.retries && ctx.Err() == nil; times++ {
		if c.failedTaskList.Len() == 0 {
			break
		}

		backoff := time.Second << times
		if backoff > 15*time.Second {
			backoff = 15 * time.Second
		}

		c.logger.Infof("Waiting %v before retry round %d/%d (%d failed tasks)...",
			backoff, times+1, c.retries, c.failedTaskList.Len())

		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
		if ctx.Err() != nil {
			break
		}

		c.taskCounter, c.failedTaskCounter = c.failedTaskCounter, concurrent.NewCounter(0, 0)
		for {
			item := c.failedTaskList.PopFront()
			if item == nil {
				break
			}
			if t, ok := item.(task.Task); ok {
				c.scheduler.pushBack(t)
			}
		}

		if err = c.handleTasks(ctx, routinePool); err != nil && !errors.Is(err, context.Canceled) {
			c.logger.Errorf("Failed to handle tasks: %v", err)
		}
	}

	closeTaskHandles(c.failedTaskList)
	closeTaskHandles(c.permanentFails)

	totalFailed := c.failedTaskList.Len() + c.permanentFails.Len()

	if saveErr := c.syncCache.Save(c.cacheFile); saveErr != nil {
		c.logger.Errorf("Failed to save sync cache %s: %v", c.cacheFile, saveErr)
	}

	endMsg := fmt.Sprintf("Synchronization finished, %v tasks failed, cost %v.",
		totalFailed, time.Since(start).String())
	c.logger.Info(color.New(color.FgGreen).Sprint(endMsg))

	if len(c.successImagesFile) != 0 {
		file, err := os.OpenFile(c.successImagesFile, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0666)
		if err != nil {
			return fmt.Errorf("open file %v error: %v", c.successImagesFile, err)
		}
		defer file.Close()

		if c.outputImagesFormat == "json" {
			encoder := json.NewEncoder(file)
			if err := encoder.Encode(c.successImagesList.Content()); err != nil {
				return fmt.Errorf("marshal success images error: %v", err)
			}
		} else {
			encoder := yaml.NewEncoder(file)
			if err := encoder.Encode(c.successImagesList.Content()); err != nil {
				return fmt.Errorf("marshal success images error: %v", err)
			}
		}
	}

	if ctx.Err() != nil {
		return ctx.Err()
	}
	if totalFailed != 0 {
		return fmt.Errorf("failed tasks exist")
	}
	return nil
}

func (c *Client) handleTasks(ctx context.Context, routinePool *ants.PoolWithFunc) error {
	stop := context.AfterFunc(ctx, func() {
		c.scheduler.mu.Lock()
		c.scheduler.cond.Broadcast()
		c.scheduler.mu.Unlock()
	})
	defer stop()

	for {
		c.scheduler.mu.Lock()
		for c.scheduler.queue.Len() == 0 && c.scheduler.active > 0 && ctx.Err() == nil {
			c.scheduler.cond.Wait()
		}

		if ctx.Err() != nil {
			c.scheduler.queue.Init()
			for c.scheduler.active > 0 {
				c.scheduler.cond.Wait()
			}
			c.scheduler.mu.Unlock()
			return ctx.Err()
		}

		if c.scheduler.queue.Len() == 0 && c.scheduler.active == 0 {
			c.scheduler.mu.Unlock()
			return nil
		}

		front := c.scheduler.queue.Front()
		c.scheduler.queue.Remove(front)
		item := front.Value.(task.Task)
		c.scheduler.active++
		c.scheduler.mu.Unlock()

		if err := routinePool.Invoke(item); err != nil {
			c.scheduler.workerDone()
			return fmt.Errorf("failed to invoke routine: %v", err)
		}
	}
}

func (c *Client) runHeartbeat(ctx context.Context) {
	ticker := time.NewTicker(c.heartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.scheduler.mu.Lock()
			active := c.scheduler.active
			queued := c.scheduler.queue.Len()
			c.scheduler.mu.Unlock()

			inFlight, summary := c.tracker.snapshot(5)
			if active == 0 && inFlight == 0 {
				continue
			}

			c.logger.Infof("Heartbeat: active=%d queued=%d failed=%d | in-flight: %s",
				active, queued, c.failedTaskList.Len(), summary)
		}
	}
}

func closeTaskHandles(l *concurrent.List) {
	if l == nil {
		return
	}
	for {
		item := l.PopFront()
		if item == nil {
			break
		}
		if t, ok := item.(task.Task); ok {
			if src := t.GetSource(); src != nil {
				_ = src.Close()
			}
			if dst := t.GetDestination(); dst != nil {
				_ = dst.Close()
			}
		}
	}
}

func isRetryableError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return false
	}

	msg := strings.ToLower(err.Error())
	nonRetryablePatterns := []string{
		"unauthorized",
		"authentication required",
		"access denied",
		"requested access to the resource is denied",
		"forbidden",
		"manifest unknown",
		"name unknown",
		"unsupported manifest type",
		"should not include",
		"format error",
		"invalid tag regex",
		"invalid repository url",
		"the digest of source and destination must match",
	}
	for _, pat := range nonRetryablePatterns {
		if strings.Contains(msg, pat) {
			return false
		}
	}
	return true
}
