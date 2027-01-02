package monitor

import (
	"cmp"
	"context"
	"encoding/json"
	"gorm.io/gorm"
	"log/slog"
	"slices"
	"strings"
	"time"
)

func acScope(s string) []string { return strings.Split(s, ",") }
func (m *Monitor) acEvaluating() bool {
	cfg := m.cfg
	return cfg.AlertCenter.Enabled && cfg.AlertCenter.Evaluate && !cfg.LocalSnapshotOnly && !cfg.LogChainOnDemandOnly && !cfg.LocalAuthBypass
}
func (m *Monitor) startAlertCenter(ctx context.Context) {
	if !m.acEvaluating() {
		return
	}
	m.goSupervised(ctx, "alert_center_eval", func(ctx context.Context) {
		for waitSourceLifecycle(ctx, time.Minute) {
			m.acEvaluate(ctx, time.Now())
		}
	})
	if m.acNotifyAllowed() {
		m.goSupervised(ctx, "alert_center_delivery", func(ctx context.Context) {
			for waitSourceLifecycle(ctx, 10*time.Second) {
				m.sendDelivery(ctx, time.Now().Unix())
			}
		})
	}
}
func acListRules(db *gorm.DB, env string, active bool) ([]acRule, error) {
	var rows []struct{ Body string }
	q := db.Table("ac_rule").Select("body").Where("env=?", env)
	if active {
		q = q.Where("enabled=1")
	}
	if err := q.Order("id").Limit(58).Find(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]acRule, 0, len(rows))
	for _, row := range rows {
		var r acRule
		if json.Unmarshal([]byte(row.Body), &r) != nil || validateRule(r) != nil {
			return nil, errWBInvalid
		}
		out = append(out, r)
	}
	return out, nil
}

type acInputs struct {
	checked              *acProblemChecks
	ProjectionError      bool
	ProblemEnd           int64
	Problems             map[int]*acProblemWindow
	Unchecked            []acProblemScan
	PreviewProblems      *acProblemScan
	MoneyRead, GroupRead bool
	Money                []CustomerHealthRow
	Target               int64
	Report               *ggRealtimeReport
}

const acRecoveryPending = "解除条件待复核，等待续读"

func (m *Monitor) evaluateRule(ctx context.Context, r acRule, cursor acCursor, now time.Time, in *acInputs, preview bool) acBatch {
	db := m.storeDB.WithContext(ctx)
	var b acBatch
	switch r.Kind {
	case "errors":
		if r.Zone != "" {
			if preview && r.Group != "rank" && in.PreviewProblems != nil {
				return m.acPreviewProblems(ctx, r, now, in.PreviewProblems)
			}
			b = m.acProblemBatch(ctx, r, now, in)
		} else {
			b = m.acErrors(db, r, now.Unix())
		}
	case "stability":
		b = m.acStability(ctx, now)
		if b.Through == 0 {
			return b
		}
	case "token":
		return m.acTokens(db, r, cursor, now.Unix(), preview)
	case "spend", "balance":
		if !in.MoneyRead {
			in.Money, in.Target, _ = m.acMoneyRows(ctx, now)
			in.MoneyRead = true
		}
		b = acMoney(r, in.Money, in.Target)
		if in.Target <= 0 {
			return acBatch{Status: "公司名单读取失败"}
		}
	case "pause":
		if !m.cfg.GroupGovernanceEnabled {
			return acBatch{Status: "分组治理关闭"}
		}
		if !in.GroupRead {
			in.Report, _ = m.loadGroupGovernanceRealtime(ctx)
			in.GroupRead = true
		}
		b = acGovernance(r, in.Report)
	default:
		return acBatch{Status: "规则未知"}
	}
	money := acCompanyKind(r.Kind)
	if !money && b.Status != "ok" || preview || r.Zone != "" && money && len(b.Facts) == 0 && b.Status != "ok" && b.Through == 0 {
		return b
	}
	// Only complete snapshots may certify disappearance of a subject.
	// Keep real below-threshold counts for an active subject, without
	// materializing inactive state for every unrelated object/reason pair.
	seen := map[string]bool{}
	below := map[string]acFact{}
	selected := b.Facts[:0]
	for _, f := range b.Facts {
		seen[f.Subject] = true
		if r.Zone == "troubleshoot" && !f.Hit {
			below[f.Subject] = f
			continue
		}
		selected = append(selected, f)
	}
	b.Facts = selected
	after := ""
	for {
		var states []acState
		q := db.Table("ac_subject_state").Where("rule=? AND condition=? AND subject>?", r.ID, r.Condition, after)
		if money {
			q = q.Where("active<>'' OR hits>0 OR last_sent>0")
		} else {
			// Continue sampling a recovered subject only while a retry can still
			// be sent. A later complete absence is positive evidence for this cycle.
			q = q.Where("active<>'' OR hits>0 OR subject IN (SELECT e.subject FROM ac_delivery d JOIN ac_event e ON e.id=d.event WHERE d.rule=? AND d.state IN ('pending','leased') AND d.kind='recovery' AND e.condition=? AND e.status='recovered')", r.ID, r.Condition)
		}
		if err := q.Order("subject").Limit(100).Find(&states).Error; err != nil {
			return acBatch{Status: "活动对象读取失败"}
		}
		for _, s := range states {
			after = s.Subject
			// A change during catch-up or the final sweep can reveal a
			// potential recovery after the initial projection. Do not let
			// either a lower count or an absent key reach applyTransition.
			f, low := below[s.Subject]
			if r.Zone == "troubleshoot" && r.Group != "rank" && s.Active == "" && (low || !seen[s.Subject]) {
				// Do not refresh the send proof of a recovered subject from
				// cached counts while its current window is unverified.
				w := in.Problems[r.Window]
				id, err := acProblemID(s.Subject)
				if b.Through != acMinute(now.Unix()) || w == nil || err != nil || !w.current[id] && (in.checked == nil || !in.checked.covers(b.Through-60*int64(r.Window), b.Through)) {
					continue
				}
			}
			if r.Zone == "troubleshoot" && r.Group != "rank" && s.Active != "" && (low || !seen[s.Subject]) {
				// An independent live opening can be ahead of the rule's
				// complete cursor. Never close it with an earlier window.
				if s.Stamp > b.Through {
					continue
				}
				w := in.Problems[r.Window]
				if !w.proves(s.Subject, b.Through) && (in.checked == nil || !in.checked.covers(b.Through-60*int64(r.Window), b.Through)) {
					return acBatch{Status: acRecoveryPending}
				}
			}
			if low {
				b.Facts = append(b.Facts, f)
			}
			if !seen[s.Subject] {
				if money {
					// Includes legacy subjects with a fingerprint suffix.
					b.Facts = append(b.Facts, acFact{Subject: s.Subject, Removed: true})
					continue
				}
				b.Facts = append(b.Facts, acCleared(r, s, b.Through))
			}
		}
		if len(states) < 100 {
			break
		}
	}
	return b
}

// The full cursor stays pinned until all negative decisions are proven.
// Only publish positive observations from complete, current minute buckets.
// A partial scan, a missing minute or a stale epoch cannot authorize a send.
func (m *Monitor) acPublishProblemHits(ctx context.Context, r acRule, c acCursor, now int64, in *acInputs) error {
	end := acMinute(now)
	from := end - int64(r.Window)*60
	epoch := acProblemEpoch(m)
	w := in.Problems[r.Window]
	pending := acBatch{Status: acRecoveryPending, Through: c.Through, Position: c.Position, Epoch: c.Epoch}
	if w == nil || w.Failed || c.Epoch != epoch || c.Through == 0 || end <= r.Effective || !in.acRangeReady(from, end) {
		return m.acPublish(ctx, r, c, pending, now)
	}
	db := m.storeDB.WithContext(ctx)
	rows, err := m.acReadProblems(db, end, r.Window)
	if err != nil {
		return m.acPublish(ctx, r, c, pending, now)
	}
	// Do not let a later hit on an existing cycle overwrite a still
	// unverified negative observation. Only independent openings may
	// move ahead of the complete cursor.
	hits := make(map[string]bool)
	for _, f := range acProblems(r, rows, nil, epoch, from, end).Facts {
		if !f.Hit {
			continue
		}
		hits[f.Subject] = true
		pending.Facts = append(pending.Facts, f)
	}
	eligible := pending.Facts[:0]
	for group := range slices.Chunk(pending.Facts, 100) {
		keys := make([]string, len(group))
		for i, f := range group {
			keys[i] = f.Subject
		}
		var pinned []string
		if err := db.Table("ac_subject_state").Where("rule=? AND condition=? AND subject IN ? AND active<>'' AND (stamp<=? OR stamp<?)",
			r.ID, r.Condition, keys, c.Through, end-60).Pluck("subject", &pinned).Error; err != nil {
			return m.acPublish(ctx, r, c, acBatch{Status: acRecoveryPending}, now)
		}
		for _, f := range group {
			if !slices.Contains(pinned, f.Subject) {
				eligible = append(eligible, f)
			}
		}
	}
	pending.Facts = eligible
	if len(w.confirmed) > 0 && w.Wait == w.First {
		verified, err := m.acVerifiedChanges(db, r, w, hits, end)
		if err != nil {
			return err
		}
		pending.Facts = append(pending.Facts, verified...)
	}
	// Use the same condition/version fencing, atomic sample, event and
	// outbox writes as full evaluation. Never acknowledge the window here.
	for {
		n := min(100, len(pending.Facts))
		if err := m.acCommitPage(ctx, r, c, pending, n, now); err != nil || n == len(pending.Facts) {
			return err
		}
		pending.Facts = pending.Facts[n:]
	}
}

// A terminal check can finish a subset of the objects in a single tick.
// Publish only their proven transitions, leaving the rule cursor pinned.
func (m *Monitor) acVerifiedChanges(db *gorm.DB, r acRule, w *acProblemWindow, hits map[string]bool, end int64) ([]acFact, error) {
	rows, err := m.acReadProblems(db, w.First, r.Window)
	if err != nil {
		return nil, err
	}
	known := make(map[string]acFact)
	for _, f := range acProblems(r, rows, nil, "", w.First-60*int64(r.Window), w.First).Facts {
		known[f.Subject] = f
	}
	var changes []acFact
	after := ""
	for {
		var states []acState
		if err := db.Table("ac_subject_state").Where("rule=? AND condition=? AND active<>'' AND stamp<=? AND subject>?", r.ID, r.Condition, w.First, after).Order("subject").Limit(100).Find(&states).Error; err != nil {
			return nil, err
		}
		for _, s := range states {
			after = s.Subject
			id, err := acProblemID(s.Subject)
			if err != nil || !w.confirmed[id] {
				continue
			}
			f, ok := known[s.Subject]
			if !ok {
				f = acCleared(r, s, w.First)
			}
			if !f.Hit {
				f.Historical = hits[s.Subject] || w.historical(r.ID, w.First, end)
				changes = append(changes, f)
			}
		}
		if len(states) < 100 {
			return changes, nil
		}
	}
}

// Give low-priority work a chance to reach the scheduler's aging threshold.
// SQL still has its own short budget; cancellation of the calling sampler
// stops a queued request and rolls back a claimed transaction.
func (m *Monitor) acShortWrite(ctx context.Context, operation string, now int64, budget time.Duration, write func(*gorm.DB) error) error {
	ctx, cancel := context.WithTimeout(ctx, localWriteAging+budget)
	defer cancel()
	return m.acWrite(ctx, operation, now, func(tx *gorm.DB) error {
		work, stop := context.WithTimeout(ctx, budget)
		defer stop()
		if err := write(tx.WithContext(work)); err != nil {
			return err
		}
		return work.Err()
	})
}

// Keep the failure visible without logging SQL, rule contents or customer data.
func (m *Monitor) acWrite(ctx context.Context, operation string, now int64, write func(*gorm.DB) error) error {
	stats, err := m.runLocalWriteWithStats(ctx, localWriteBackground, write)
	if err != nil {
		m.acWriteFailed(now)
	}
	if err != nil || stats.Queue+stats.Begin+stats.Body+stats.Finish >= 250*time.Millisecond {
		slog.Warn("alert center local write", "operation", operation, "stage", stats.Stage, "failure", localWriteFailureType(err), "attempts", stats.Attempts, "queue_ms", stats.Queue.Milliseconds(), "begin_ms", stats.Begin.Milliseconds(), "body_ms", stats.Body.Milliseconds(), "finish_ms", stats.Finish.Milliseconds())
	}
	return err
}
func (m *Monitor) acWriteFailed(now int64) { m.acFailures.Add(1); m.acFailedAt.Store(now) }
func (m *Monitor) acEvaluate(ctx context.Context, now time.Time) {
	m.acEvaluateInputs(ctx, now, &acInputs{})
}
func (m *Monitor) acEvaluateInputs(ctx context.Context, now time.Time, in *acInputs) {
	if !m.acEvaluating() {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	db := m.storeDB.WithContext(ctx)
	rules, err := acListRules(db, m.cfg.AlertCenter.Environment, true)
	if err != nil {
		return
	}
	m.acPrepareSources(ctx, now, rules, in)
	// Admit underrepresented zones first; a full publication page must
	// not always take the slots released by the preceding delivery.
	if err := acOrderEvaluation(db, m.cfg.AlertCenter.Environment, rules, now.Unix()); err != nil {
		return
	}
	for _, r := range rules {
		if ctx.Err() != nil {
			return
		}
		cursor, err := acCursorFor(db, r)
		if err != nil {
			continue
		}
		m.acEvaluateWindows(ctx, r, cursor, now, in)
		if r.Zone == "token" {
			m.acDueCandidates(ctx, r, now.Unix())
		}
	}
	m.acMaintain(ctx, now.Unix())
}
func (m *Monitor) acPrepareSources(ctx context.Context, now time.Time, rules []acRule, in *acInputs) {
	var counters []acRule
	for _, r := range rules {
		if r.Zone == "troubleshoot" && r.Group != "rank" {
			counters = append(counters, r)
		}
		if r.Zone == "token" && !m.acWatchReady(m.storeDB.WithContext(ctx)) {
			if err := m.acReconcileWatch(ctx); err != nil {
				m.acWriteFailed(now.Unix())
			}
		}
	}
	if len(counters) > 0 {
		work, cancel := context.WithTimeout(ctx, 14*time.Second)
		defer cancel()
		in.ProjectionError = m.acProjectProblems(work, now.Unix(), counters, in) != nil
	}
}

// A paged projection can take multiple ticks. Consume missing windows
// in order. Yield for a new notification so the sender can observe the
// opening before a later, empty window closes it. No source reads here.
func (m *Monitor) acEvaluateWindows(ctx context.Context, r acRule, cursor acCursor, now time.Time, in *acInputs) {
	count := r.Zone == "troubleshoot" && r.Group != "rank"
	w := in.Problems[r.Window]
	read, stop := context.WithTimeout(ctx, acRuleBudget(r, false))
	defer stop()
	latest := acMinute(now.Unix())
	for range 4 {
		in.ProblemEnd = 0
		if count && cursor.Through > 0 && cursor.Through < latest {
			in.ProblemEnd = cursor.Through + 60
		}
		b := m.evaluateRule(read, r, cursor, now, in, false)
		if count && b.Status == acRecoveryPending {
			_ = m.acPublishProblemHits(read, r, cursor, now.Unix(), in)
			return
		}
		if count && b.Status == "ok" && w.historical(r.ID, b.Through, latest) {
			b.Status = "partial"
			for i := range b.Facts {
				b.Facts[i].Historical = true
			}
		}
		if count && b.Status == "ok" && b.Through < latest && w != nil && b.Through != w.ordinary[r.ID] &&
			slices.ContainsFunc(b.Facts, func(f acFact) bool { return f.Hit }) {
			// Deadlines observed while another recovery was pending are
			// enough to reconstruct the ledger, not to send old openings.
			// Missing minutes leave delivery waiting for a complete sample.
			if !in.acRangeReady(b.Through-60*int64(r.Window), latest) {
				b.Status = "partial"
			} else {
				hits, err := acContinuingHits(m.storeDB.WithContext(read), m.cfg.AlertCenter.Environment, b.Epoch, r, b.Through, latest)
				if err != nil {
					b.Status = "partial"
				} else {
					for i, f := range b.Facts {
						if f.Hit && !hits[f.Subject] {
							b.Facts[i].Historical = true
						}
					}
				}
			}
		}
		// A genuine intervening recovery remains in the event ledger.
		// If the same reason has already returned, it is not a current
		// recovery and must not be followed by an obsolete all-clear.
		if count && (b.Status == "ok" || b.Status == "partial") && b.Through < latest && slices.ContainsFunc(b.Facts, func(f acFact) bool { return !f.Hit && !f.Historical }) {
			rows, err := m.acReadProblems(m.storeDB.WithContext(read), latest, r.Window)
			if err != nil {
				_ = m.acPublishProblemHits(read, r, cursor, now.Unix(), in)
				return
			}
			hits := acProblemHits(r, rows)
			for i, f := range b.Facts {
				if !f.Hit && hits[f.Subject] {
					b.Facts[i].Historical = true
				}
			}
		}
		if err := m.acPublish(ctx, r, cursor, b, now.Unix()); err != nil {
			return
		}
		if !count || b.Through <= cursor.Through || b.Through >= latest || b.Status != "ok" && b.Status != "partial" {
			return
		}
		if w == nil || b.Through >= w.End {
			return
		}
		// Give a newly verified transition its own dispatch opportunity
		// before a different subject can pin the next boundary. A stale
		// recovery still needs a more recent sample before it can be sent.
		var queued bool
		if err := m.storeDB.WithContext(read).Raw("SELECT EXISTS(SELECT 1 FROM ac_delivery WHERE rule=? AND (kind='open' OR (kind='recovery' AND sequence>=?)) AND sequence=? AND state IN ('pending','leased','sending'))", r.ID, now.Unix()-300, b.Through).Scan(&queued).Error; err != nil || queued {
			return
		}
		next, err := acCursorFor(m.storeDB.WithContext(read), r)
		if err != nil || next.Through != b.Through {
			return
		}
		cursor = next
	}
}

func acOrderEvaluation(db *gorm.DB, env string, rules []acRule, now int64) error {
	if len(rules) < 2 {
		return nil
	}
	type occupancy struct {
		Receiver string
		N, Turn  int64
	}
	var counts []occupancy
	if err := db.Raw(`SELECT g.id AS receiver, coalesce(t.turn,0) AS turn,
	(SELECT count(*) FROM ac_delivery d WHERE d.env=g.env AND d.receiver=g.id AND d.state IN ('pending','leased','sending') AND NOT `+acDeferredSQL+`) AS n
	FROM ac_receiver_group g LEFT JOIN ac_dispatch_turn t ON t.env=g.env AND t.receiver=g.id
	WHERE g.env=? AND g.id IN ('zone:troubleshoot','zone:maintenance','zone:governance','zone:token')`, env).Scan(&counts).Error; err != nil {
		return err
	}
	byID := map[string]occupancy{}
	for _, v := range counts {
		byID[v.Receiver] = v
	}
	i := int(now/60) % len(rules)
	if i > 0 {
		copy(rules, append(slices.Clone(rules[i:]), rules[:i]...))
	}
	slices.SortStableFunc(rules, func(a, b acRule) int {
		x, y := byID[a.Receiver], byID[b.Receiver]
		return cmp.Or(cmp.Compare(x.N, y.N), cmp.Compare(x.Turn, y.Turn))
	})
	return nil
}
