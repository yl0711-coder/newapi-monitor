package monitor

import (
	"context"
	"sync"
	"time"

	"gorm.io/gorm"
)

// The global minute projection check behind request quality does not depend
// on whose usage is viewed: it scans every channel and user minute of the
// window. Repeating it for every account turned one analysis into seconds of
// SQLite work on the production host. Its verdict is reused only while the
// minute finalize state is byte-for-byte unchanged (the finalizer rewrites it
// at least every few minutes, and every repair or migration rewrites it too)
// and for at most analysisProjectionTTL, the same freshness the analysis
// response cache already keys on.
const (
	analysisProjectionTTL     = 5 * time.Minute
	analysisProjectionEntries = 64
)

type analysisProjectionKey struct {
	state    MetricFinalizeState
	from, to int64
}

type analysisProjectionEntry struct {
	result reportProjectionResult
	at     time.Time
}

type analysisProjectionCache struct {
	mu      sync.Mutex
	entries map[analysisProjectionKey]analysisProjectionEntry
}

func (m *Monitor) analysisProjectionCoverage(ctx context.Context, tx *gorm.DB, state MetricFinalizeState, from, to int64) (reportProjectionResult, error) {
	key := analysisProjectionKey{state: state, from: from, to: to}
	cache := &m.analysisProjections
	now := time.Now()
	cache.mu.Lock()
	if entry, ok := cache.entries[key]; ok && now.Sub(entry.at) < analysisProjectionTTL {
		cache.mu.Unlock()
		return entry.result, nil
	}
	cache.mu.Unlock()
	result, err := capacityProjectionCoverage(ctx, tx, from, to)
	if err != nil {
		return result, err
	}
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.entries == nil || len(cache.entries) >= analysisProjectionEntries {
		cache.entries = map[analysisProjectionKey]analysisProjectionEntry{}
	}
	for k, entry := range cache.entries {
		if k.state != state || now.Sub(entry.at) >= analysisProjectionTTL {
			delete(cache.entries, k)
		}
	}
	cache.entries[key] = analysisProjectionEntry{result: result, at: now}
	return result, nil
}
