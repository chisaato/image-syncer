package client

import (
	"fmt"
	"sort"
	"strings"
	gosync "sync"
	"sync/atomic"
	"time"
)

type inFlightEntry struct {
	id             uint64
	desc           string
	stage          string
	startedAt      time.Time
	stageStartedAt time.Time
}

// taskTracker records currently running tasks and their sub-stages for periodic heartbeat logs.
type taskTracker struct {
	nextID atomic.Uint64

	mu      gosync.Mutex
	entries map[uint64]*inFlightEntry
}

func newTaskTracker() *taskTracker {
	return &taskTracker{
		entries: make(map[uint64]*inFlightEntry),
	}
}

func (t *taskTracker) start(desc string) *taskHandle {
	now := time.Now()
	id := t.nextID.Add(1)
	entry := &inFlightEntry{
		id:             id,
		desc:           desc,
		stage:          "init",
		startedAt:      now,
		stageStartedAt: now,
	}
	t.mu.Lock()
	t.entries[id] = entry
	t.mu.Unlock()
	return &taskHandle{tracker: t, id: id}
}

func (t *taskTracker) setStage(id uint64, stage string) {
	now := time.Now()
	t.mu.Lock()
	if e, ok := t.entries[id]; ok {
		e.stage = stage
		e.stageStartedAt = now
	}
	t.mu.Unlock()
}

func (t *taskTracker) currentStage(id uint64) string {
	t.mu.Lock()
	defer t.mu.Unlock()
	if e, ok := t.entries[id]; ok {
		return e.stage
	}
	return ""
}

func (t *taskTracker) finish(id uint64) {
	t.mu.Lock()
	delete(t.entries, id)
	t.mu.Unlock()
}

// snapshot returns up to maxItems longest-running in-flight tasks formatted for heartbeat output.
func (t *taskTracker) snapshot(maxItems int) (int, string) {
	now := time.Now()
	t.mu.Lock()
	list := make([]inFlightEntry, 0, len(t.entries))
	for _, e := range t.entries {
		list = append(list, *e)
	}
	t.mu.Unlock()

	if len(list) == 0 {
		return 0, ""
	}

	sort.Slice(list, func(i, j int) bool {
		return list[i].startedAt.Before(list[j].startedAt)
	})

	limit := len(list)
	if maxItems > 0 && limit > maxItems {
		limit = maxItems
	}

	parts := make([]string, 0, limit)
	for i := 0; i < limit; i++ {
		e := list[i]
		parts = append(parts, fmt.Sprintf("%s [stage=%s, stage_elapsed=%s, total=%s]",
			e.desc, e.stage, now.Sub(e.stageStartedAt).Round(time.Second), now.Sub(e.startedAt).Round(time.Second)))
	}
	if len(list) > limit {
		parts = append(parts, fmt.Sprintf("...+%d more", len(list)-limit))
	}
	return len(list), strings.Join(parts, "; ")
}

type taskHandle struct {
	tracker *taskTracker
	id      uint64
}

func (h *taskHandle) SetStage(stage string) {
	if h == nil || h.tracker == nil {
		return
	}
	h.tracker.setStage(h.id, stage)
}

func (h *taskHandle) Stage() string {
	if h == nil || h.tracker == nil {
		return ""
	}
	return h.tracker.currentStage(h.id)
}

func (h *taskHandle) Done() {
	if h == nil || h.tracker == nil {
		return
	}
	h.tracker.finish(h.id)
}
