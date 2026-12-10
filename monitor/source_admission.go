package monitor

import (
	"context"
	"slices"
	"time"
)

type sourceSlots uint8

const (
	sourceUsageSlot sourceSlots = 1 << iota
	sourceAggregateSlot
	sourceBackgroundSlot
	usageSourceCapacity = 2
)

type sourceAdmissionWaiter struct {
	ctx      context.Context
	slots    sourceSlots
	priority backgroundSourcePriority
	queued   time.Time
	granted  bool
}

// All readers waiting for a shared permit have one FIFO position. A fact is
// runnable only when it can take its background turn and both usage permits
// together. Other runnable readers can use capacity during its cooldown.
func (m *Monitor) acquireSourceSlots(ctx context.Context, slots sourceSlots, priority backgroundSourcePriority) error {
	w := &sourceAdmissionWaiter{ctx: ctx, slots: slots, priority: priority, queued: time.Now()}
	m.backgroundSourceScheduleMu.Lock()
	defer m.backgroundSourceScheduleMu.Unlock()
	m.ensureBackgroundSourceNotifyLocked()
	if m.usageSourceBudget == nil {
		m.usageSourceBudget = make(chan struct{}, usageSourceCapacity)
		m.usageGate = make(chan struct{}, 1)
	}
	m.sourceAdmissionWaiters = append(m.sourceAdmissionWaiters, w)
	for {
		err := ctx.Err()
		if err == nil && slots&sourceBackgroundSlot != 0 && !m.sourceAccessAllowed() {
			err = errSourceNotReady
		}
		if err != nil {
			if w.granted {
				m.releaseSourceSlotsLocked(slots)
			} else {
				i := slices.Index(m.sourceAdmissionWaiters, w)
				m.sourceAdmissionWaiters = slices.Delete(m.sourceAdmissionWaiters, i, i+1)
			}
			m.signalBackgroundSourceLocked()
			return err
		}
		if w.granted {
			return nil
		}
		now := time.Now()
		if i := m.nextSourceWaiterLocked(now); i >= 0 {
			next := m.sourceAdmissionWaiters[i]
			m.sourceAdmissionWaiters = slices.Delete(m.sourceAdmissionWaiters, i, i+1)
			if next.slots&sourceUsageSlot != 0 {
				m.usageSourceBudget <- struct{}{}
				m.usageSourceInUse.Add(1)
			}
			if next.slots&sourceAggregateSlot != 0 {
				m.usageGate <- struct{}{}
			}
			if next.slots&sourceBackgroundSlot != 0 {
				m.backgroundSourceActive = true
				m.backgroundSourceLastStart.Store(now.UnixNano())
				m.backgroundSourceStarts.Add(1)
			}
			next.granted = true
			m.signalBackgroundSourceLocked()
			continue
		}
		notify := m.backgroundSourceNotify
		var wait time.Duration
		if slots&sourceBackgroundSlot != 0 {
			wait = m.backgroundSourceStartAtLocked(priority).Sub(now)
			if priority == backgroundSourceLow {
				untilStarved := w.queued.Add(backgroundSourceLowStarvation).Sub(now)
				if untilStarved > 0 && (wait <= 0 || untilStarved < wait) {
					wait = untilStarved
				}
			}
		}
		m.backgroundSourceScheduleMu.Unlock()
		// Cancellation is not handled here: the loop re-reads ctx.Err() at the
		// top and releases or dequeues the waiter under the lock.
		_ = waitForBackgroundSourceChange(ctx, notify, wait)
		m.backgroundSourceScheduleMu.Lock()
	}
}

// Pick the earliest runnable usage reader and the highest-priority runnable
// background reader. If both need the same budget, FIFO breaks the tie.
func (m *Monitor) nextSourceWaiterLocked(now time.Time) int {
	foreground, background, bestRank := -1, -1, -1
	for i, w := range m.sourceAdmissionWaiters {
		if w.ctx.Err() != nil ||
			w.slots&sourceUsageSlot != 0 && len(m.usageSourceBudget) == cap(m.usageSourceBudget) ||
			w.slots&sourceAggregateSlot != 0 && len(m.usageGate) == cap(m.usageGate) {
			continue
		}
		if w.slots&sourceBackgroundSlot == 0 {
			if foreground < 0 {
				foreground = i
			}
			continue
		}
		if m.backgroundSourceActive || !m.sourceAccessAllowed() || now.Before(m.backgroundSourceStartAtLocked(w.priority)) {
			continue
		}
		rank := 0 // Low readers remain FIFO, including when several have aged.
		switch {
		case w.priority == backgroundSourceCritical:
			rank = 3
		case w.priority == backgroundSourceLow && now.Sub(w.queued) >= backgroundSourceLowStarvation:
			rank = 2
		case w.priority == backgroundSourceHigh:
			rank = 1
		}
		if rank > bestRank {
			bestRank, background = rank, i
		}
	}
	if foreground < 0 || background >= 0 && background < foreground {
		return background
	}
	return foreground
}

func (m *Monitor) releaseSourceSlots(slots sourceSlots) {
	m.backgroundSourceScheduleMu.Lock()
	defer m.backgroundSourceScheduleMu.Unlock()
	m.releaseSourceSlotsLocked(slots)
	m.signalBackgroundSourceLocked()
}

func (m *Monitor) releaseSourceSlotsLocked(slots sourceSlots) {
	if slots&sourceBackgroundSlot != 0 {
		m.backgroundSourceActive = false
	}
	if slots&sourceAggregateSlot != 0 {
		<-m.usageGate
	}
	if slots&sourceUsageSlot != 0 {
		<-m.usageSourceBudget
		m.usageSourceInUse.Add(-1)
	}
}
