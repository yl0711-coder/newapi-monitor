package monitor

import (
	"sync"

	analysis "github.com/yl0711-coder/newapi-monitor/internal/customeranalysis"
)

// analysisHourCache keeps the totals of member-hours that already passed the
// full check (rows hashed and counted against their completion proof). A hit
// needs the same user, hour, source epoch and content hash as the proof read
// in the current request, so republished or rebuilt hours are re-read and
// re-checked. It saves re-reading fact rows that are scattered across a large
// database file; proofs and member states are still read on every request.
type analysisHourCache struct {
	mu      sync.Mutex
	entries map[analysisHourCacheKey]analysis.Totals
}

type analysisHourCacheKey struct {
	user, hour  int64
	epoch, hash string
}

// About 25 MB at the limit; a full map is dropped and refilled rather than
// tracking recency, because a page view re-adds what it needs.
const analysisHourCacheLimit = 100_000

func (c *analysisHourCache) get(k analysisHourCacheKey) (analysis.Totals, bool) {
	if c == nil || k.hash == "" {
		return analysis.Totals{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	t, ok := c.entries[k]
	return t, ok
}

func (c *analysisHourCache) put(k analysisHourCacheKey, t analysis.Totals) {
	if c == nil || k.hash == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil || len(c.entries) >= analysisHourCacheLimit {
		c.entries = make(map[analysisHourCacheKey]analysis.Totals)
	}
	c.entries[k] = t
}

func (c *analysisHourCache) len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}
