package monitor

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"gorm.io/gorm"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Counts use the same normalized primary reason as the default page. The
// digest keeps different messages separate without persisting error text.
type acProblem struct {
	Channel, Customer                                      int64
	ChannelName, CustomerName, Group, Model, Reason, Label string
}
type acProblemCount struct {
	acProblem
	Count int
	// Local projection only. A change of owner, reason or minute must
	// replace the contribution of a log, not add another one.
	IDs []int64 `json:",omitempty"`
}
type acProblemMinute struct {
	Bucket int64
	Rows   []acProblemCount
}
type acProblemScan struct {
	From, To, BeforeTs, BeforeID int64
	Target                       int64 `json:",omitempty"`
	Minutes                      []acProblemMinute
	Live                         bool              `json:",omitempty"`
	Progress                     int64             `json:",omitempty"` // last committed page, never a retry timestamp
	Final                        bool              `json:",omitempty"`
	Objects                      []acProblemObject `json:",omitempty"`
}

type acProblemObject struct {
	Channel, Customer int64
}

func acSafeName(s string) string {
	v, ok := cwBusinessLabelWithSpaces(s, 96, true)
	if !ok || v == "" || strings.ContainsAny(v, "@:\r\n") {
		return "未知"
	}
	if clean, _ := stabilityProblemText(v); clean != v {
		return "未知"
	}
	return v
}
func acReason(row LogChainRow) (string, string) {
	reason := logChainPrimaryReason(row)
	key := wbDigest("ac-reason/v1", reason)
	label := "错误"
	if slices.Contains([]string{"流内失败", "正常输出上限", "响应未完成", "模型拒绝", "客户端断连", "扣费未交付", "未交付·未扣费", "交付未扣费"}, reason) {
		label = reason
	} else if logChainUnifiedQuotaReason(row) != "" {
		label = "额度或账户限制（统一判定）"
	} else if row.Type != 5 {
		label = "异常消费"

	} else if row.UpstreamStatusCode >= 100 && row.UpstreamStatusCode <= 599 {
		label = fmt.Sprintf("HTTP %d", row.UpstreamStatusCode)
	} else if code := stabilityProblemCode(row.Content); len(code) == 3 {
		if _, err := strconv.Atoi(code); err == nil {
			label = "HTTP " + code
		}
	}
	if meaning := map[string]string{"HTTP 429": "请求受限", "HTTP 401": "身份验证失败", "HTTP 403": "访问被拒绝", "HTTP 502": "网关错误", "HTTP 503": "服务不可用", "HTTP 504": "网关超时"}[label]; meaning != "" {
		label += " " + meaning
	}
	return key, label + " · " + key[:10]
}

func acProblemOf(row LogChainRow) acProblem {
	key, label := acReason(row)
	return acProblem{Channel: row.ChannelID, Customer: row.UserID, ChannelName: acSafeName(row.ChannelName), CustomerName: acSafeName(row.Member), Group: acSafeName(row.Group), Model: acSafeName(row.ModelName), Reason: key, Label: label}
}

// Source reads start at least two seconds apart, so the queue needs its own
// budget: sharing the query's two seconds starved alerts while Token caught up.
// At most four pages a minute are read, which keeps the high lane bounded.
const (
	acSourceWait  = 5 * time.Second
	acSourceQuery = 2 * time.Second
	acLocalRead   = 2 * time.Second
)

// acRuleBudget bounds one rule. A rule that reads the source also needs the
// queue's own budget; otherwise the wait leaves the query almost no time.
func acRuleBudget(r acRule, preview bool) time.Duration {
	if r.Zone == "troubleshoot" && (preview || r.Group == "rank") {
		return acSourceWait + acSourceQuery + acLocalRead
	}
	return acLocalRead
}

// Reserve both shared permits together. Never keep the interactive lane while
// waiting for a bulk slot. Handoff to the next interactive request on contention.
func (m *Monitor) acProblemRead(ctx context.Context, read func(context.Context) error) error {
	if m.prodDB == nil || !m.acEvaluating() || m.usageInteractiveWaiters.Load() > 0 {
		return errWBForbidden
	}
	const slots = sourceUsageSlot | sourceBackgroundSlot
	wait, stop := context.WithTimeout(ctx, acSourceWait)
	err := m.acquireSourceSlots(wait, slots, backgroundSourceHigh)
	stop()
	if err != nil {
		return err
	}
	defer m.releaseSourceSlots(slots)
	m.initLogChainGate()
	select {
	case m.logChainGate <- struct{}{}:
		defer func() { <-m.logChainGate }()
	default:
		return errWBLimit
	}
	if m.usageInteractiveWaiters.Load() > 0 {
		return errWBLimit
	}
	query, cancel := context.WithTimeout(ctx, acSourceQuery)
	defer cancel()
	if err := read(query); err != nil {
		return err
	}
	if err := query.Err(); err != nil {
		return err
	}
	at := time.Now()
	m.sourceReadLastSuccess.Store(&at)
	return nil
}

func (m *Monitor) acProblemIdentityQuery(s logChainScope, ids []int64) (string, []any) {
	col, state := m.logUpstreamIDColumn()
	keys, args := usageIn("id", ids)
	where, filters := logChainWhere(s, nil)
	src := "logs"
	if m.logChainCanSplit() {
		// This path knows the exact keys, including on the consumption
		// branch. Do not turn a missing ID into a time-range scan.
		src += " FORCE INDEX (PRIMARY)"
	}
	q := "SELECT" + logChainSourceColumns(col, state == "available") + " FROM " + src +
		" WHERE " + keys + " AND " + where + " " + logChainOrderBySQL(false) + " LIMIT " + strconv.Itoa(s.Limit+1)
	return logChainPackedPageQuery(q, state == "available", false), append(args, filters...)
}

func (m *Monitor) acProblemPage(ctx context.Context, s logChainScope, channels ...int64) ([]LogChainRow, bool, error) {
	return m.acFilteredProblemPage(ctx, s, channels, nil)
}

func (m *Monitor) acFilteredProblemPage(ctx context.Context, s logChainScope, channels, ids []int64) ([]LogChainRow, bool, error) {
	return m.acProblemDetail(ctx, s, channels, ids, nil)
}

func (m *Monitor) acProblemDetail(ctx context.Context, s logChainScope, channels, ids []int64, proof acObjectVersion) ([]LogChainRow, bool, error) {
	return m.acReadProblemPage(ctx, s, channels, ids, proof, nil)
}

func (m *Monitor) acReadProblemPage(ctx context.Context, s logChainScope, channels, ids []int64, proof acObjectVersion, tail acLiveHashes) ([]LogChainRow, bool, error) {
	s.Anomaly = anomalyErrAnom
	s.deferListFaultRefresh = true
	var rows []LogChainRow
	var more bool
	err := m.acProblemRead(ctx, func(ctx context.Context) error {
		var err error
		switch {
		case proof != nil || tail != nil:
			rows, more, err = m.acObjectPage(ctx, s, channels, proof, tail)
		case len(ids) == 0:
			rows, more, err = m.queryLogChainPage(ctx, s, channels)
		case len(ids) > logChainMaxLimit || len(channels) != 0 || s.UserID != 0:
			return errWBInvalid
		default:
			// Recheck disappeared identities without the old owner filter.
			q, args := m.acProblemIdentityQuery(s, ids)
			rows, more, err = m.readLogChainPage(ctx, s, q, args)
		}
		return err
	})
	if err != nil {
		return nil, false, err
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err = m.attachChannelSnaps(ctx, rows); err != nil {
		return nil, false, err
	}
	if err = m.attachNginxEvidence(ctx, rows); err != nil {
		return nil, false, err
	}
	if m.cfg.UpstreamErrorLogSyncEnabled {
		if err = m.attachLogChainUpstreamMatches(ctx, rows); err != nil {
			return nil, false, err
		}
	}
	logChainRefreshFaults(rows)
	if err = m.attachSavedLogChainDiagnoses(ctx, rows); err != nil {
		return nil, false, err
	}
	return rows, more, ctx.Err()
}

func acProblemEpoch(m *Monitor) string {
	if m.cfg.UsageFactsHistorySourceEpoch == "" {
		return ""
	}
	return "err_anom/v1/" + m.cfg.UsageFactsHistorySourceEpoch
}

func acCompareProblem(a, b acProblemCount) int {
	if a.Channel != b.Channel {
		return cmp.Compare(a.Channel, b.Channel)
	}
	if a.Customer != b.Customer {
		return cmp.Compare(a.Customer, b.Customer)
	}
	return cmp.Or(strings.Compare(a.Reason, b.Reason), strings.Compare(a.Group, b.Group), strings.Compare(a.Model, b.Model), strings.Compare(a.ChannelName, b.ChannelName), strings.Compare(a.CustomerName, b.CustomerName), strings.Compare(a.Label, b.Label))
}

func (s *acProblemScan) appendPage(rows []LogChainRow, more bool) error {
	if more && len(rows) == 0 {
		return errWBInvalid
	}
	groups := map[int64]map[acProblem][]int64{}
	seen := map[int64]bool{}
	for _, r := range rows {
		if seen[r.ID] {
			continue
		}
		seen[r.ID] = true
		if r.ID <= 0 || r.CreatedAt < s.From || r.CreatedAt >= s.To || s.BeforeTs > 0 && (r.CreatedAt > s.BeforeTs || r.CreatedAt == s.BeforeTs && r.ID >= s.BeforeID) {
			return errWBInvalid
		}
		s.BeforeTs, s.BeforeID = r.CreatedAt, r.ID
		if r.Type != 5 && len(r.AnomalyTags) == 0 {
			continue
		}
		at := acMinute(r.CreatedAt)
		if groups[at] == nil {
			groups[at] = map[acProblem][]int64{}
		}
		key := acProblemOf(r)
		groups[at][key] = append(groups[at][key], r.ID)
	}
	// Rows can move past the (created_at,id) cursor between reads.
	// A later observation of the same identity owns both dimensions.
	for _, minute := range s.Minutes {
		counts := groups[minute.Bucket]
		if counts == nil {
			counts = map[acProblem][]int64{}
			groups[minute.Bucket] = counts
		}
		for _, v := range minute.Rows {
			if len(v.IDs) != v.Count {
				return errWBConflict
			}
			for _, id := range v.IDs {
				if !seen[id] {
					counts[v.acProblem] = append(counts[v.acProblem], id)
				}
			}
		}
	}
	s.Minutes = nil
	for at := s.From; at < s.To; at += 60 {
		s.Minutes = append(s.Minutes, acProblemMinute{Bucket: at, Rows: acProblemGroups(groups[at])})
	}
	return nil
}

// Live reads and rotating checks have separate durable continuations. A
// completed check stores only its next upper bound (From == To).
func acLoadProblemScan(db *gorm.DB, env, key string, now int64) (acProblemScan, error) {
	var saved struct {
		Body    string
		Updated int64
	}
	var s acProblemScan
	if err := db.Table("ac_problem_scan").Where("env=? AND epoch=?", env, key).Limit(1).Find(&saved).Error; err != nil || saved.Body == "" {
		return s, err
	}
	if err := json.Unmarshal([]byte(saved.Body), &s); err != nil {
		return s, err
	}
	if s.Target != 0 && (s.Target < s.From || s.Target > acMinute(now) || s.Target%60 != 0) {
		return s, errWBInvalid
	}
	if s.From > s.To || s.To > acMinute(now) || s.To-s.From > 7200 || s.From%60 != 0 || s.To%60 != 0 {
		return s, errWBInvalid
	}
	// Pre-upgrade projections lack per-row identities. Re-read only
	// their bounded interval; a legacy aggregate is not a page proof.
	for _, b := range s.Minutes {
		if slices.ContainsFunc(b.Rows, func(v acProblemCount) bool { return len(v.IDs) != v.Count }) {
			s.BeforeID, s.BeforeTs, s.Minutes = 0, 0, nil
			break
		}
	}
	// Only uninterrupted pagination of a once-current boundary is live.
	// An old range resumed after downtime remains a historical observation.
	progress := s.Progress
	if progress == 0 {
		// Old checkpoints and unstarted jobs have no progress proof.
		// A retry may have rewritten updated long after their deadline.
		progress = min(saved.Updated, max(s.Target, s.To))
	}
	if now-progress > 120 || progress > now {
		s.Live = false
	}
	return s, nil
}

// Each window owns its next evaluation and any unfinished read. Only
// complete minute projections are shared. A broader window can therefore
// backfill its older prefix without withholding a shorter counter.
type acProblemWindow struct {
	key              string
	rules            []acRule
	Wait             int64
	Width            int
	First, End, Live int64
	Failed           bool
	recovery         acProblemScan
	verified         int64
	confirmed        map[acProblemObject]bool
	current          map[acProblemObject]bool
	backlog          bool
	page             int64 // a live source page completed on this attempt
	ordinary         map[string]int64
	observed         map[string][]int64
	historyBefore    map[string]int64
}

// Minutes records deadlines observed during internal scheduling. It cannot
// attest that a particular reason is still firing. Only Page identifies a
// normal live pagination result, separately from backlog evaluation.
type acProblemJournal struct {
	Condition, Success, HistoryBefore int64
	Minutes                           []int64
	Page                              int64 `json:",omitempty"`
	Adjacent                          bool  `json:",omitempty"`
	Current                           int64 `json:",omitempty"`
}

// Record live evaluation deadlines, not coverage. A round can spend its
// last page on an earlier boundary; only committed work, never a failed
// source read, can preserve that deadline. Do not infer missing ticks
// between entries. A scheduler outage invalidates the journal.
func (m *Monitor) acRememberProblemMinutes(ctx context.Context, now int64, windows []*acProblemWindow, p *acProblemChecks, in *acInputs) error {
	env, epoch := m.cfg.AlertCenter.Environment, acProblemEpoch(m)
	end := acMinute(now)
	return m.acShortWrite(ctx, "problem_observed", now, 500*time.Millisecond, func(tx *gorm.DB) error {
		for _, w := range windows {
			w.observed = make(map[string][]int64)
			w.ordinary = make(map[string]int64)
			w.historyBefore = make(map[string]int64)
			for _, r := range w.rules {
				key := "observed/" + r.ID + "/" + epoch
				var prev struct {
					Body    string
					Updated int64
				}
				if err := tx.Table("ac_problem_scan").Where("env=? AND epoch=?", env, key).Limit(1).Find(&prev).Error; err != nil {
					return err
				}
				var log acProblemJournal
				if prev.Updated <= now && prev.Body != "" {
					if err := json.Unmarshal([]byte(prev.Body), &log); err != nil {
						return err
					}
				}
				if log.Success == 0 && len(log.Minutes) != 0 {
					log.Success = slices.Max(log.Minutes)
				}
				if log.Condition != r.Condition {
					log = acProblemJournal{Condition: r.Condition}
				}
				if log.Success > 0 && (now-log.Success > 120 || log.Success > now) {
					// Even a catch-up window only a minute behind may have
					// expired by the time the source actually returned.
					log.Minutes = nil
					log.Page = 0
					log.HistoryBefore = end
				}
				previous, adjacent := log.Page, log.Adjacent
				log.Page, log.Adjacent, log.Current = 0, false, 0
				if !w.Failed && !p.interrupted {
					if in.acRangeReady(w.First-int64(r.Window)*60, end) {
						log.Current = end
					}
					if w.page == w.First && w.page < end {
						log.Page = w.page
					} else if !adjacent && previous > 0 && previous+60 == w.First && acMinute(prev.Updated) == w.First && end == w.First+60 && !w.recovering() {
						// The adjacent sealed minute can be queued behind the
						// last page (e.g. 801 rows in a one-minute counter).
						log.Page = w.First
						log.Adjacent = true
					}
				}
				w.ordinary[r.ID] = log.Page
				log.Minutes = slices.DeleteFunc(log.Minutes, func(at int64) bool {
					return at < max(w.First, end-3600) || at <= r.Effective || at > end
				})
				live := !w.Failed && p.progress && !p.interrupted && (p.checked[end-60] || w.backlog || p.pages == 0)
				if live {
					log.Success = now
					if end > r.Effective && !slices.Contains(log.Minutes, end) {
						log.Minutes = append(log.Minutes, end)
					}
				}
				w.observed[r.ID] = log.Minutes
				w.historyBefore[r.ID] = log.HistoryBefore
				if err := tx.Exec("INSERT OR REPLACE INTO ac_problem_scan VALUES(?,?,?,?)", env, key, wbJSON(log), now).Error; err != nil {
					return err
				}
			}
		}
		return nil
	})
}

func (w *acProblemWindow) liveAt(rule string, end int64) bool {
	return w != nil && (w.Live == end || slices.Contains(w.observed[rule], end))
}

func (w *acProblemWindow) historical(rule string, end, latest int64) bool {
	return w != nil && end < w.historyBefore[rule] || end < latest-120 && !w.liveAt(rule, end)
}

func (w *acProblemWindow) recoveryKey(epoch string) string {
	return "verify/recovery/" + strconv.Itoa(w.Width) + "/" + epoch
}

func (w *acProblemWindow) recovering() bool {
	return w.recovery.From < w.recovery.To
}

func (m *Monitor) acScanStart(db *gorm.DB, now int64, key string, w *acProblemWindow) (acProblemScan, error) {
	env, epoch := m.cfg.AlertCenter.Environment, acProblemEpoch(m)
	saved, err := acLoadProblemScan(db, env, key, now)
	if err != nil || saved.From < saved.To {
		w.End = max(saved.Target, saved.To)
		w.First = min(w.First, w.End)
		return saved, err
	}
	from := w.First - int64(w.Width)*60
	var buckets []int64
	if err := db.Table("ac_problem_minute").Where(`env=? AND epoch=? AND bucket>=? AND bucket<? AND (body IN ('null','[]') OR instr(body,'"IDs":')>0)`, env, epoch, from, w.End).Order("bucket").Pluck("bucket", &buckets).Error; err != nil {
		return saved, err
	}
	// A short counter may have just filled the tail. Trim only contiguous
	// prefixes and suffixes: a hole in the middle must still be fetched.
	to := w.End
	for _, b := range buckets {
		if b != from {
			break
		}
		from += 60
	}
	for i := len(buckets) - 1; i >= 0 && to > from && buckets[i] == to-60; i-- {
		to -= 60
	}
	return acProblemScan{From: from, To: to, Target: w.End, Live: w.End == acMinute(now)}, nil
}

func (m *Monitor) acProblemWindows(db *gorm.DB, now int64, rules []acRule, in *acInputs) ([]*acProblemWindow, error) {
	latest := acMinute(now)
	in.Problems = make(map[int]*acProblemWindow)
	var out []*acProblemWindow
	for _, r := range rules {
		if r.Window < 1 || r.Window > 60 {
			return nil, errWBInvalid
		}
		c, err := acCursorFor(db, r)
		if err != nil {
			return nil, err
		}
		first, end := latest, latest
		if c.Epoch == acProblemEpoch(m) && c.Through > 0 && c.Through < latest {
			first, end = c.Through+60, min(latest, c.Through+240)
		}
		if w := in.Problems[r.Window]; w != nil {
			w.rules = append(w.rules, r)
			w.First, w.End = min(w.First, first), min(w.End, end)
			w.backlog = w.backlog || c.Status != "ok"
			continue
		}
		w := &acProblemWindow{rules: []acRule{r}, Width: r.Window, First: first, End: end, backlog: c.Status != "ok" && c.Through > 0}
		in.Problems[r.Window] = w
		out = append(out, w)
	}
	slices.SortFunc(out, func(a, b *acProblemWindow) int { return cmp.Compare(a.Width, b.Width) })
	for _, w := range out {
		s, err := acLoadProblemScan(db, m.cfg.AlertCenter.Environment, w.recoveryKey(acProblemEpoch(m)), now)
		if err != nil {
			w.Failed = true
			continue
		}
		if s.From < s.To && s.Target == w.First && s.From >= w.First-int64(w.Width)*60 && s.To <= w.First {
			w.recovery = s
			// Keep ingesting while an older decision is pinned. Never
			// expand the scan across an outage or the journal's age limit.
			if s.Live && latest-w.First <= 3600 {
				w.End = latest
			}
		}
	}
	return out, nil
}

// Counts guide the size of a check, never its completeness. The timestamp
// can precede insertion and a correction can reuse its ID. Check the last
// eligible minute of each window before sweeping the shared interior.
type acProblemChecks struct {
	pages                 int
	from                  int64
	checked               map[int64]bool
	resumed               map[int64]bool
	paged                 map[int64]bool
	lastPaged             bool
	counts                map[int64]int
	progress, interrupted bool
	sealed                map[int64]acLiveMinute
}

// Keep only the ordered fingerprints from this tick's complete live reads.
// The persisted checkpoint contains per-minute reductions, never raw logs.
type acLiveHashes map[int64][]acLiveHash

type acLiveHash struct {
	channel, customer int64
	digest            string
}

type acLiveMinute struct {
	projection acProblemMinute
	hashes     []acLiveHash
}

func (p *acProblemChecks) mark(s acProblemScan) {
	for b := s.From; b < s.To; b += 60 {
		p.checked[b] = true
		if p.lastPaged {
			if p.paged == nil {
				p.paged = make(map[int64]bool)
			}
			p.paged[b] = true
		} else {
			delete(p.paged, b)
		}
		if s.BeforeID != 0 {
			if p.resumed == nil {
				p.resumed = make(map[int64]bool)
			}
			p.resumed[b] = true
		} else {
			delete(p.resumed, b)
		}
	}
}

func (p *acProblemChecks) portion(from, to int64, recent bool) acProblemScan {
	s := acProblemScan{}
	left := logChainMaxLimit
	for from < to {
		b := from
		if recent {
			b = to - 60
			to -= 60
		} else {
			from += 60
		}
		if p.checked[b] {
			if s.From != s.To {
				break
			}
			continue
		}
		if s.From != s.To && p.counts[b] > left {
			break
		}
		if s.From == s.To {
			s.From, s.To = b, b+60
		} else {
			s.From, s.To = min(s.From, b), max(s.To, b+60)
		}
		left -= p.counts[b]
		if left <= 0 {
			break
		}
	}
	return s
}

// A range with From < To is outstanding even before it has a page cursor.
// Keep the target independent of the new live watermark and of other widths.
type acProblemEdge struct {
	window  *acProblemWindow
	key     string
	scan    acProblemScan
	resumed bool
}

func (m *Monitor) acProblemEdges(db *gorm.DB, now int64, windows []*acProblemWindow, p *acProblemChecks) []acProblemEdge {
	latest := acMinute(now)
	to := latest
	var jobs []acProblemEdge
	for _, w := range windows {
		if w.Failed || w.recovering() {
			continue
		}
		start := w.First - int64(w.Width)*60
		key := "verify/" + w.key
		s, err := acLoadProblemScan(db, m.cfg.AlertCenter.Environment, key, now)
		if err != nil {
			w.Failed = true
			continue
		}
		resumed := s.From < s.To && s.To > start && s.Target == w.First
		if !resumed {
			if w.End < latest || start >= to {
				continue
			}
			s = p.portion(start, to, false)
			s.Target = w.First
			s.Live = w.First == latest
		}
		to = min(to, start)
		if s.From < s.To {
			jobs = append(jobs, acProblemEdge{w, key, s, resumed})
		}
	}
	// An older unstarted edge gets a turn before a new short-window
	// check. Within one target, finish the shorter range first.
	slices.SortStableFunc(jobs, func(a, b acProblemEdge) int {
		return cmp.Compare(a.scan.Target, b.scan.Target)
	})
	return jobs
}

func (m *Monitor) acProblemCheck(ctx context.Context, now int64, windows []*acProblemWindow, p *acProblemChecks, pages int, in *acInputs) error {
	env, epoch := m.cfg.AlertCenter.Environment, acProblemEpoch(m)
	db := m.storeDB.WithContext(ctx)
	latest := acMinute(now)
	from := latest
	for _, w := range windows {
		if !w.Failed && w.End == latest {
			from = min(from, w.First-int64(w.Width)*60)
		}
	}
	var buckets []struct {
		Bucket int64
		N      int
	}
	err := db.Raw(`SELECT bucket,coalesce((SELECT sum(json_extract(j.value,'$.Count')) FROM json_each(body) j),0) AS n
 FROM ac_problem_minute WHERE env=? AND epoch=? AND bucket>=? AND bucket<?`, env, epoch, from, latest).Scan(&buckets).Error
	if err != nil {
		return err
	}
	for _, b := range buckets {
		p.counts[b.Bucket] = b.N
	}
	jobs := m.acProblemEdges(db, now, windows, p)
	for i, j := range jobs {
		s, w := j.scan, j.window
		reserve := 0
		if i+1 < len(jobs) && pages > 1 && (jobs[i+1].resumed || j.resumed) {
			reserve = 1
		}
		left := pages - reserve
		err := m.acScanProblemPages(ctx, now, j.key, s, &left, p)
		pages = left + reserve
		if err != nil {
			in.Unchecked = append(in.Unchecked, s)
			continue
		}
		if j.resumed && s.Target == w.First {
			w.End = w.First
		}
		if s.Live && s.Target == w.First {
			w.Live = w.First
			w.page = w.First
		}
		p.mark(s)
	}
	p.pages = pages
	p.from = from
	return nil
}

// The scheduler may reuse pages from this tick. A page boundary, even
// within this tick, cannot certify disappearance of an active subject.
func (p *acProblemChecks) scanned(from, to int64) bool {
	for at := from; at < to; at += 60 {
		if !p.checked[at] || p.resumed[at] {
			return false
		}
	}
	return true
}

func (p *acProblemChecks) covers(from, to int64) bool {
	for at := from; at < to; at += 60 {
		if p.paged[at] {
			return false
		}
	}
	return p.scanned(from, to)
}

func acProblemID(subject string) (acProblemObject, error) {
	name, _, ok := strings.Cut(subject, " / ")
	group, value, _ := strings.Cut(name, " ")
	id, err := strconv.ParseInt(value, 10, 64)
	if !ok || err != nil || id <= 0 {
		return acProblemObject{}, errWBInvalid
	}
	switch group {
	case "渠道":
		return acProblemObject{Channel: id}, nil
	case "客户":
		return acProblemObject{Customer: id}, nil
	}
	return acProblemObject{}, errWBInvalid
}

func (m *Monitor) acRecoveryObjects(db *gorm.DB, r acRule, end int64, objects map[acProblemObject]bool) error {
	q := db.Table("ac_event").Where("rule=? AND status='active' AND condition=? AND through<=?", r.ID, r.Condition, end)
	var present bool
	if err := db.Raw("SELECT EXISTS(SELECT 1 FROM ac_event WHERE rule=? AND status='active' AND condition=?)", r.ID, r.Condition).Scan(&present).Error; err != nil || !present {
		return err
	}
	rows, err := m.acReadProblems(db, end, r.Window)
	if err != nil {
		return err
	}
	hit := acProblemHits(r, rows)
	after := ""
	for {
		var active []string
		if err := q.Session(&gorm.Session{}).Where("subject>?", after).Order("subject").Limit(100).Pluck("subject", &active).Error; err != nil {
			return err
		}
		for _, subject := range active {
			if !hit[subject] {
				id, err := acProblemID(subject)
				if err != nil {
					return err
				}
				objects[id] = true
			}
			after = subject
		}
		if len(active) < 100 {
			return nil
		}
	}
}

func (m *Monitor) acRecoverySubjects(ctx context.Context, w *acProblemWindow, end int64) ([]acProblemObject, error) {
	objects := make(map[acProblemObject]bool)
	for _, r := range w.rules {
		if err := m.acRecoveryObjects(m.storeDB.WithContext(ctx), r, end, objects); err != nil {
			return nil, err
		}
	}
	return acSortedObjects(objects), nil
}

func acSortedObjects(objects map[acProblemObject]bool) []acProblemObject {
	out := make([]acProblemObject, 0, len(objects))
	for id := range objects {
		out = append(out, id)
	}
	slices.SortFunc(out, func(a, b acProblemObject) int {
		return cmp.Or(cmp.Compare(a.Channel, b.Channel), cmp.Compare(a.Customer, b.Customer))
	})
	return out
}

// A minute holds only an ordered SHA-256 frontier. The raw source fields
// never enter a checkpoint. Use the existing 16-way reduction so every
// GROUP_CONCAT stays within MySQL's default 1024-byte limit.
type acObjectVersion map[int64]tokenGapWire

func (m *Monitor) acSourceHashSQL(upstream bool) string {
	fields := []string{"id", "created_at", "c_type", "c_uid", "c_uname", "c_group", "c_token", "c_chid", "c_model", "c_pt", "c_ct", "c_ut", "c_stream", "c_quota", "c_content", "c_other", "c_reqid"}
	if upstream {
		fields = append(fields, "c_upreqid")
	}
	if !m.logChainCanSplit() {
		// The SQLite source uses a typed tuple, including nullable quota
		// and duration. One encoding for the page and its final proof.
		return "token_gap_sha(json_array(" + strings.Join(fields, ",") + "))"
	}
	for i, col := range fields {
		fields[i] = "COALESCE(HEX(CAST(" + col + " AS BINARY)),'-')"
	}
	return "LOWER(SHA2(CONCAT_WS(':'," + strings.Join(fields, ",") + "),256))"
}

// Select a digest alongside the exact input to the regular decoder, in
// the SAME statement. Only commit the page's hashes after enrichment.
func (m *Monitor) acObjectPage(ctx context.Context, s logChainScope, channels []int64, proof acObjectVersion, tail acLiveHashes) ([]LogChainRow, bool, error) {
	q, args := m.logChainPageQuery(s, channels)
	upstream := strings.Contains(q, " AS c_upreqid")
	q = "SELECT /*+ MAX_EXECUTION_TIME(2000) */ " + m.acSourceHashSQL(upstream) + ", a.* FROM (" + q + ") a " + logChainOrderBySQL(false)
	rs, err := m.prodDB.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, false, err
	}
	defer rs.Close()
	var out []LogChainRow
	var more bool
	for rs.Next() {
		var digest string
		r, err := m.decodeLogChainSourceRow(func(fields ...any) error {
			return rs.Scan(append([]any{&digest}, fields...)...)
		}, upstream, true, 0)
		if err != nil {
			return nil, false, err
		}
		if len(digest) != tokenGapHashWidth || more {
			return nil, false, errWBInvalid
		}
		if len(out) == s.Limit {
			more = true
			continue
		}
		// acFilteredProblemPage refreshes the fault after all evidence
		// providers have run, just as in readLogChainPage.
		if r.needsLogChainFaultRefresh() {
			r.refreshDiagnosticFacts()
		} else if f := logChainAttributeFaultWithEvidence(r, r.AnomalyTags); f.Fault != "" {
			logChainApplyFault(&r, f)
		}
		b := acMinute(r.CreatedAt)
		if tail != nil {
			tail[b] = append(tail[b], acLiveHash{r.ChannelID, r.UserID, digest})
		} else {
			wire := proof[b]
			wire.add(digest)
			proof[b] = wire
		}
		out = append(out, r)
	}
	return out, more, rs.Err()
}

// Only the isolated SQLite source can pack the ordered leaf hashes in
// one aggregate. Bound its input, including the overflow row, to 1 MiB.
const acPackedLeafLimit = (1 << 20) / tokenGapHashWidth

// Reuse the indexed err_anom branches. At most the observed cardinality
// plus one can reach the reduction. No detail rows are returned here.
func (m *Monitor) acVersionInput(s logChainScope, channels []int64, n int64) (string, []any) {
	col, state := m.logUpstreamIDColumn()
	columns := logChainSourceColumns(col, state == "available")
	s.Anomaly = anomalyErrAnom
	first := s
	if m.logChainCanSplit() {
		first.Anomaly, first.ErrorOnly = "", true
	}
	where, args := logChainWhere(first, channels)
	limit := " LIMIT " + strconv.FormatInt(n+1, 10)
	q := "SELECT" + columns + " FROM " + m.logChainSourceClause(first, channels) + " WHERE " + where + limit
	if m.logChainCanSplit() {
		second, more, _ := logChainSplitErrAnom(s, channels)
		q = "SELECT * FROM ((" + q + ") UNION ALL (SELECT" + columns + " FROM " + m.logChainSourceClause(s, channels) +
			" WHERE " + second + limit + ")) both_types" + limit
		args = append(args, more...)
	} else if n < acPackedLeafLimit {
		return "SELECT created_at-created_at%60 AS bucket," + m.acSourceHashSQL(state == "available") +
			" AS d FROM (" + q + ") matched ORDER BY created_at DESC,id DESC", args
	}
	return "SELECT created_at-created_at%60 AS bucket, ROW_NUMBER() OVER (PARTITION BY created_at-created_at%60 ORDER BY created_at DESC,id DESC) AS rn, 1 AS span," +
		m.acSourceHashSQL(state == "available") + " AS d FROM (" + q + ") matched ORDER BY bucket,rn", args
}

// A single consistent, nonlocking source statement proves every projected
// minute, including empty minutes, at the decision boundary. A partial group,
// a weak isolation level or an extra row cannot certify disappearance.
func (m *Monitor) acVersionQuery(s logChainScope, channels []int64, version acObjectVersion) (string, []any, error) {
	var n, largest int64
	for b, wire := range version {
		if b < s.FromTs || b >= s.ToTs || b%60 != 0 || !wire.valid() || wire.Rows <= 0 || wire.Rows > 4<<20 {
			return "", nil, errWBInvalid
		}
		n += wire.Rows
		largest = max(largest, wire.Rows)
	}
	if s.ToTs <= s.FromTs || s.ToTs-s.FromTs > 7200 || s.BeforeID != 0 || n < 0 || (len(channels) == 0) == (s.UserID == 0) {
		return "", nil, errWBInvalid
	}
	q, args := m.acVersionInput(s, channels, n)
	local := !m.logChainCanSplit()
	group := "GROUP_CONCAT(d ORDER BY rn SEPARATOR '')"
	stable := "(@@session.autocommit=1 AND @@session.transaction_isolation IN ('READ-COMMITTED','REPEATABLE-READ','SERIALIZABLE') AND (SELECT ENGINE FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='logs')='InnoDB')"
	if local {
		group = "GROUP_CONCAT(d,'')"
		stable = "(SELECT read_uncommitted=0 FROM pragma_read_uncommitted)"
		if n < acPackedLeafLimit {
			// Compute the same 16-way reduction inside this statement.
			// Only a count and a compact digest per minute leave SQLite.
			return "SELECT " + stable + ",coalesce(bucket,-1),coalesce(n,0),coalesce(digest,'') FROM (SELECT 1 AS probe) anchor LEFT JOIN (" +
				"SELECT bucket,COUNT(*) AS n,CASE WHEN COUNT(*)=COUNT(d) THEN ac_minute_manifest(" + group + "," +
				strconv.FormatInt(largest, 10) + ") END AS digest FROM (" + q +
				") nodes GROUP BY bucket) manifest ON 1=1 ORDER BY bucket LIMIT 121", args, nil
		}
	}
	stride := int64(1)
	for largest >= tokenGapGroupSize {
		stride *= tokenGapGroupSize
		hash := "LOWER(SHA2(" + group + ",256))"
		if local {
			hash = "token_gap_sha(" + group + ")"
		}
		q = "SELECT bucket, MIN(rn) AS rn, SUM(span) AS span, CASE WHEN COUNT(d)=COUNT(*) AND LENGTH(" + group + ")=64*COUNT(*) THEN " +
			hash + " END AS d FROM (" + q + ") children GROUP BY bucket," +
			tokenGapBucket(local, "(rn-1)", stride) + " ORDER BY bucket,rn"
		largest /= tokenGapGroupSize
	}
	return "SELECT /*+ MAX_EXECUTION_TIME(2000) */ " + stable + ",coalesce(bucket,-1),coalesce(n,0),coalesce(digest,'') FROM (SELECT 1 AS probe) anchor LEFT JOIN (" +
		"SELECT bucket,SUM(span) AS n,CASE WHEN COUNT(*)=COUNT(d) THEN " + group + " END AS digest FROM (" + q +
		") nodes GROUP BY bucket) manifest ON 1=1 ORDER BY bucket LIMIT 121", args, nil
}

func (v acObjectVersion) matches(rs *sql.Rows) (bool, error) {
	var largest int64
	for _, w := range v {
		largest = max(largest, w.Rows)
	}
	seen := 0
	last := int64(-2)
	for rs.Next() {
		var stable bool
		var b, n int64
		var got string
		if err := rs.Scan(&stable, &b, &n, &got); err != nil {
			return false, err
		}
		if !stable || b <= last {
			return false, errWBInvalid
		}
		last = b
		if b == -1 && n == 0 {
			continue
		}
		w := v[b]
		if n <= 0 || w.Rows != n {
			return false, nil
		}
		want := w.top()
		// Shorter minutes have fewer tree levels than the largest one.
		for size, top := w.Rows, largest; top >= tokenGapGroupSize; size, top = size/tokenGapGroupSize, top/tokenGapGroupSize {
			if size < tokenGapGroupSize {
				want = tokenMeterHash([]byte(want))
			}
		}
		if len(got) != len(want) {
			return false, errWBInvalid
		}
		if got != want {
			return false, nil
		}
		seen++
	}
	return last != -2 && seen == len(v), rs.Err()
}

func (m *Monitor) acVerifyVersion(ctx context.Context, scope logChainScope, channels []int64, version acObjectVersion) (bool, error) {
	var same bool
	err := m.acProblemRead(ctx, func(ctx context.Context) error {
		q, args, err := m.acVersionQuery(scope, channels, version)
		if err != nil {
			return err
		}
		rs, err := m.prodDB.QueryContext(ctx, q, args...)
		if err != nil {
			return err
		}
		defer rs.Close()
		same, err = version.matches(rs)
		return err
	})
	return same, err
}

// Object scans are separate from the shared minute cursor. A continuation
// owns one fixed interval and one set of filters across ticks and restarts.
// Matching passes are only a candidate. Verify the underlying source at
// publication, including a completed prefix carried across a restart.
type acObjectWork struct {
	Version  acObjectVersion
	Paged    bool `json:",omitempty"`
	Scan     acProblemScan
	Digest   string            `json:",omitempty"`
	Complete []acProblemMinute `json:",omitempty"`
	Tail     []acProblemMinute `json:",omitempty"`
	Missing  []int64           `json:",omitempty"`
	Moved    []acProblemMinute `json:",omitempty"`
	Checked  bool              `json:",omitempty"`
}

func acObjectFilter(objects []acProblemObject) ([]int64, int64, error) {
	var channels []int64
	for _, id := range objects {
		switch {
		case id.Channel > 0 && id.Customer == 0:
			channels = append(channels, id.Channel)
		case id.Customer > 0 && id.Channel == 0 && len(objects) == 1:
			return nil, id.Customer, nil
		default:
			return nil, 0, errWBInvalid
		}
	}
	if len(channels) == 0 {
		return nil, 0, errWBInvalid
	}
	return channels, 0, nil
}

func (m *Monitor) acObjectPass(ctx context.Context, now int64, work *acObjectWork, p *acProblemChecks) (bool, error) {
	s := &work.Scan
	channels, user, err := acObjectFilter(s.Objects)
	if err != nil {
		return false, err
	}
	resumed := s.BeforeID != 0
	for p.pages > 0 {
		// The last minute can straddle two pages. Discard even that
		// partial hash if decoding or local enrichment is interrupted.
		next := maps.Clone(work.Version)
		scope := logChainScope{FromTs: s.From, ToTs: s.To, Limit: logChainMaxLimit, UserID: user, BeforeID: s.BeforeID, BeforeTs: s.BeforeTs}
		p.pages--
		rows, more, err := m.acProblemDetail(ctx, scope, channels, nil, next)
		if err != nil {
			return false, err
		}
		if err = s.appendPage(rows, more); err != nil {
			return false, err
		}
		work.Version = next
		work.Paged = work.Paged || more || resumed
		s.Progress = now
		if more {
			continue
		}
		if resumed || work.Digest != "" {
			digest := wbDigest("ac-object", wbJSON(s.Minutes))
			if work.Digest != digest {
				work.Digest = digest
				for b := range work.Version {
					if b >= s.From && b < s.To {
						delete(work.Version, b)
					}
				}
				s.BeforeID, s.BeforeTs, s.Minutes = 0, 0, nil
				resumed = false
				continue
			}
		}
		work.Complete = append(work.Complete, s.Minutes...)
		s.BeforeID, s.BeforeTs, s.Minutes = 0, 0, nil
		work.Digest = ""
		return true, nil
	}
	return false, nil
}

// The two comparison passes have a fixed upper bound. Accumulate later
// complete minutes in parallel from the live lane, including empty ones.
// Filter raw hashes before reduction (source order matters). Only the
// final single-statement manifest can certify the joined interval.
func (work *acObjectWork) collectTail(p *acProblemChecks, to int64) {
	s := &work.Scan
	if s.To >= to || p.sealed == nil {
		return
	}
	channels, user, err := acObjectFilter(s.Objects)
	if err != nil {
		return
	}
	from := s.To
	if n := len(work.Tail); n > 0 {
		from = work.Tail[n-1].Bucket + 60
	}
	for b := from; b < to; b += 60 {
		live, ok := p.sealed[b]
		if !ok {
			break
		}
		minute := acProblemMinute{Bucket: b}
		for _, v := range live.projection.Rows {
			if user > 0 && v.Customer == user || slices.Contains(channels, v.Channel) {
				minute.Rows = append(minute.Rows, v)
			}
		}
		var wire tokenGapWire
		for _, h := range live.hashes {
			if user > 0 && h.customer == user || slices.Contains(channels, h.channel) {
				wire.add(h.digest)
			}
		}
		if wire.Rows > 0 {
			work.Version[b] = wire
		}
		work.Tail = append(work.Tail, minute)
		work.Paged = true
	}
}

func (m *Monitor) acRefreshProblemObjects(ctx context.Context, now, from, to int64, work *acObjectWork, p *acProblemChecks, key string) (bool, error) {
	s := &work.Scan
	if len(s.Objects) == 0 || to-from > 7200 || s.To > to || s.From >= s.To || s.To-s.From > 7200 {
		return false, errWBConflict
	}
	for {
		work.collectTail(p, to)
		if len(work.Complete) == 0 || work.Complete[len(work.Complete)-1].Bucket < s.To-60 {
			if ok, err := m.acObjectPass(ctx, now, work, p); err != nil || !ok {
				return false, err
			}
		}
		if len(work.Tail) > 0 {
			for _, b := range work.Tail {
				if b.Bucket != s.To || b.Bucket >= to {
					return false, errWBConflict
				}
				s.To += 60
			}
			work.Complete = append(work.Complete, work.Tail...)
			work.Tail = nil
		}
		if s.To == to || !work.Paged && p.covers(s.To, to) {
			break
		}
		// The old interval has a fixed fence. Only read the tail that
		// arrived during pagination, not the entire rolling window again.
		s.From, s.To = s.To, s.To+60
		for s.To < to {
			if _, ok := p.sealed[s.To]; ok {
				break
			}
			s.To += 60
		}
		work.Paged = true
		work.Checked = false
		work.Moved = nil
		// Collect any available suffix before yielding, even if the
		// missing intermediate minute needs a page on the next tick.
	}
	base := max(from, work.Complete[0].Bucket)
	if base >= s.To {
		return false, errWBConflict
	}
	if !work.Checked {
		old, err := m.acReadProblems(m.storeDB.WithContext(ctx), s.To, int((s.To-base)/60))
		if err != nil {
			return false, err
		}
		work.Missing = acMissingProblemIDs(old, work.Complete, s.Objects)
		work.Checked = true
	}
	for len(work.Missing) > 0 {
		if p.pages == 0 {
			return false, nil
		}
		n := min(len(work.Missing), logChainMaxLimit)
		// Probe only these primary keys, over the bounded projection lifetime.
		// A change of minute can also move a log outside this rule's width.
		scope := logChainScope{FromTs: acMinute(now) - 7200, ToTs: acMinute(now), Limit: logChainMaxLimit}
		p.pages--
		rows, more, err := m.acFilteredProblemPage(ctx, scope, nil, work.Missing[:n])
		if err != nil {
			return false, err
		}
		if more {
			return false, errWBConflict
		}
		moved := acProblemScan{From: scope.FromTs, To: scope.ToTs, Minutes: work.Moved}
		if err = moved.appendPage(rows, false); err != nil {
			return false, err
		}
		work.Moved = moved.Minutes
		work.Missing = work.Missing[n:]
		s.Progress = now
	}
	if work.Paged {
		if p.pages == 0 {
			return false, nil
		}
		channels, user, err := acObjectFilter(s.Objects)
		if err != nil {
			return false, err
		}
		p.pages--
		scope := logChainScope{FromTs: work.Complete[0].Bucket, ToTs: s.To, UserID: user}
		same, err := m.acVerifyVersion(ctx, scope, channels, work.Version)
		if err != nil {
			return false, err
		}
		if !same {
			// Never publish a stale prefix, even if two passes agreed.
			// Keep the same owners and original decision interval pinned.
			*work = acObjectWork{Scan: acProblemScan{From: from, To: to, Objects: s.Objects, Progress: now}, Version: make(acObjectVersion)}
			return false, nil
		}
	}
	return true, m.acReplaceProblemObjects(ctx, now, base, work, key)
}

func acMissingProblemIDs(old []acProblemCount, next []acProblemMinute, objects []acProblemObject) []int64 {
	present := map[int64]bool{}
	for _, b := range next {
		for _, v := range b.Rows {
			for _, id := range v.IDs {
				present[id] = true
			}
		}
	}
	channels, user, _ := acObjectFilter(objects)
	var ids []int64
	for _, v := range old {
		if !slices.Contains(channels, v.Channel) && (user == 0 || user != v.Customer) {
			continue
		}
		for _, id := range v.IDs {
			if !present[id] {
				ids = append(ids, id)
			}
		}
	}
	return ids
}

// Reconcile the previous and new owners by source ID, including changes
// across minutes. Missing IDs have already been checked without owner filters.
// Only the complete set is published, in the same short local transaction.
func (m *Monitor) acReplaceProblemObjects(ctx context.Context, now, from int64, work *acObjectWork, key string) error {
	env, epoch := m.cfg.AlertCenter.Environment, acProblemEpoch(m)
	s := work.Scan
	channels, user, err := acObjectFilter(s.Objects)
	if err != nil {
		return err
	}
	fresh := map[int64][]acProblemCount{}
	replace := map[int64]bool{}
	outside := map[int64][]acProblemCount{}
	for i, part := range [][]acProblemMinute{work.Complete, work.Moved} {
		for _, b := range part {
			if i == 0 && (b.Bucket < from || b.Bucket >= s.To) {
				continue
			}
			for _, v := range b.Rows {
				for _, id := range v.IDs {
					if replace[id] {
						return errWBConflict
					}
					replace[id] = true
				}
			}
			if b.Bucket < from || b.Bucket >= s.To {
				if len(b.Rows) > 0 {
					outside[b.Bucket] = b.Rows
				}
			} else {
				fresh[b.Bucket] = append(fresh[b.Bucket], b.Rows...)
			}
		}
	}
	return m.acShortWrite(ctx, "problem_object", now, 500*time.Millisecond, func(tx *gorm.DB) error {
		var buckets []struct {
			Bucket int64
			Body   string
		}
		if err := tx.Table("ac_problem_minute").Select("bucket,body").Where("env=? AND epoch=? AND bucket>=? AND bucket<?", env, epoch, from, s.To).Order("bucket").Find(&buckets).Error; err != nil {
			return err
		}
		if len(buckets) != int((s.To-from)/60) {
			return errWBConflict
		}
		for i, b := range buckets {
			var old []acProblemCount
			if b.Bucket != from+60*int64(i) || json.Unmarshal([]byte(b.Body), &old) != nil {
				return errWBConflict
			}
			groups := map[acProblem][]int64{}
			for _, v := range old {
				if len(v.IDs) != v.Count {
					return errWBConflict
				}
				if slices.Contains(channels, v.Channel) || user > 0 && v.Customer == user {
					continue
				}
				for _, id := range v.IDs {
					if !replace[id] {
						groups[v.acProblem] = append(groups[v.acProblem], id)
					}
				}
			}
			for _, v := range fresh[b.Bucket] {
				groups[v.acProblem] = append(groups[v.acProblem], v.IDs...)
			}
			next := acProblemGroups(groups)
			if body := wbJSON(next); body != b.Body {
				if err := tx.Exec("UPDATE ac_problem_minute SET body=? WHERE env=? AND epoch=? AND bucket=?", body, env, epoch, b.Bucket).Error; err != nil {
					return err
				}
			}
		}
		if err := acRelocateProblemIDs(tx, env, epoch, from, s.To, acMinute(now), replace, outside); err != nil {
			return err
		}
		return tx.Exec("DELETE FROM ac_problem_scan WHERE env=? AND epoch=?", env, key).Error
	})
}

// IDs are unique across overlapping counter windows, not just within the
// selected object. Correct existing neighbouring minutes in the same write.
// A targeted result can never create or certify a missing minute.
func acRelocateProblemIDs(tx *gorm.DB, env, epoch string, from, to, latest int64, incoming map[int64]bool, outside map[int64][]acProblemCount) error {
	if len(incoming) == 0 {
		return nil
	}
	var buckets []struct {
		Bucket int64
		Body   string
	}
	err := tx.Table("ac_problem_minute").Select("bucket,body").Where("env=? AND epoch=? AND bucket>=? AND bucket<? AND (bucket<? OR bucket>=?)", env, epoch, latest-7200, latest, from, to).Find(&buckets).Error
	if err != nil {
		return err
	}
	for _, b := range buckets {
		extra := outside[b.Bucket]
		if len(extra) == 0 && (b.Body == "null" || b.Body == "[]") {
			continue
		}
		var old []acProblemCount
		if json.Unmarshal([]byte(b.Body), &old) != nil {
			return errWBConflict
		}
		if slices.ContainsFunc(old, func(v acProblemCount) bool { return len(v.IDs) != v.Count }) {
			continue
		} // legacy: read again before use
		changed := len(extra) > 0
		for i, row := range old {
			ids := slices.DeleteFunc(row.IDs, func(id int64) bool { return incoming[id] })
			if len(ids) != row.Count {
				changed = true
				old[i].IDs = ids
			}
		}
		if !changed {
			continue
		}
		groups := map[acProblem][]int64{}
		for _, v := range append(old, extra...) {
			if len(v.IDs) > 0 {
				groups[v.acProblem] = append(groups[v.acProblem], v.IDs...)
			}
		}
		if err := tx.Exec("UPDATE ac_problem_minute SET body=? WHERE env=? AND epoch=? AND bucket=?", wbJSON(acProblemGroups(groups)), env, epoch, b.Bucket).Error; err != nil {
			return err
		}
	}
	return nil
}

func acProblemGroups(groups map[acProblem][]int64) []acProblemCount {
	var rows []acProblemCount
	for k, ids := range groups {
		slices.Sort(ids)
		rows = append(rows, acProblemCount{k, len(ids), ids})
	}
	slices.SortFunc(rows, acCompareProblem)
	return rows
}

func (m *Monitor) acFinishRecovery(ctx context.Context, now int64, w *acProblemWindow, p *acProblemChecks, s acProblemScan) bool {
	end := s.Target
	from := end - int64(w.Width)*60
	latest := acMinute(now)
	if !s.Live && latest-end > 120 {
		latest = end // historical transitions cannot authorize a current notification
	}
	if p.covers(from, latest) {
		return true
	}
	// Keep the original suspects even when the stale suffix now makes
	// one of them appear positive. New negatives need their own proof.
	objects, err := m.acRecoverySubjects(ctx, w, end)
	if err != nil {
		return false
	}
	all := make(map[acProblemObject]bool)
	for _, id := range objects {
		all[id] = true
	}
	for _, id := range s.Objects {
		all[id] = true
	}
	w.confirmed = make(map[acProblemObject]bool)
	before := p.pages
	remaining := m.acConfirmObjects(ctx, now, from, latest, "objects/"+w.recoveryKey(acProblemEpoch(m))+"/"+strconv.FormatInt(end, 10), acSortedObjects(all), p, w.confirmed)
	if len(remaining) > 0 {
		if len(w.confirmed) > 0 || before > p.pages && !p.interrupted {
			if s.Live {
				w.Live = end
			}
			// Commit the remaining identities before publishing any decisions.
			// An interrupted publication is reconstructed from active events.
			s = acProblemScan{From: from, To: end, Target: end, Objects: remaining, Live: s.Live, Progress: now, Final: true}
			if err = m.acShortWrite(ctx, "problem_remaining", now, 500*time.Millisecond, func(tx *gorm.DB) error {
				return tx.Exec("INSERT OR REPLACE INTO ac_problem_scan VALUES(?,?,?,?)", m.cfg.AlertCenter.Environment, w.recoveryKey(acProblemEpoch(m)), wbJSON(s), now).Error
			}); err != nil {
				w.confirmed = nil
			}
		}
		return false
	}
	return true
}

// A channel filter can be shared, a customer filter cannot: combining
// both would select an intersection. Use the projection only to estimate
// batch sizes. Completion always depends on actual source pagination.
func (m *Monitor) acObjectOrder(ctx context.Context, from, to int64, objects []acProblemObject) (map[acProblemObject]int, error) {
	if from >= to || to-from > 7200 {
		return nil, errWBInvalid
	}
	counts := map[acProblemObject]int{}
	rows, err := m.acReadProblems(m.storeDB.WithContext(ctx), to, int((to-from)/60))
	if err != nil {
		return nil, err
	}
	for _, r := range rows {
		counts[acProblemObject{Channel: r.Channel}] += r.Count
		counts[acProblemObject{Customer: r.Customer}] += r.Count
	}
	slices.SortStableFunc(objects, func(a, b acProblemObject) int { return cmp.Compare(counts[a], counts[b]) })
	return counts, nil
}

func acObjectBatch(objects []acProblemObject, counts map[acProblemObject]int, pages int) []acProblemObject {
	n, total := 1, counts[objects[0]]
	for n < min(100, len(objects)) && objects[0].Channel > 0 && objects[n].Channel > 0 {
		total += counts[objects[n]]
		if total > pages*logChainMaxLimit {
			break
		}
		n++
	}
	return objects[:n]
}

func (m *Monitor) acObjectCheckpoint(ctx context.Context, now int64, key string, work acObjectWork) error {
	body := wbJSON(work)
	if len(body) > 4<<20 {
		return errWBLimit
	}
	return m.acShortWrite(ctx, "problem_checkpoint", now, 500*time.Millisecond, func(tx *gorm.DB) error {
		return tx.Exec("INSERT OR REPLACE INTO ac_problem_scan VALUES(?,?,?,?)", m.cfg.AlertCenter.Environment, key, body, now).Error
	})
}

func (m *Monitor) acConfirmObjects(ctx context.Context, now, from, to int64, key string, objects []acProblemObject, p *acProblemChecks, done map[acProblemObject]bool) []acProblemObject {
	if len(objects) == 0 || p.pages <= 0 {
		return objects
	}
	counts, err := m.acObjectOrder(ctx, from, to, objects)
	if err != nil {
		return objects
	}
	var saved struct{ Body string }
	var work acObjectWork
	db := m.storeDB.WithContext(ctx)
	err = db.Table("ac_problem_scan").Where("env=? AND epoch=?", m.cfg.AlertCenter.Environment, key).Limit(1).Find(&saved).Error
	if err != nil || saved.Body != "" && json.Unmarshal([]byte(saved.Body), &work) != nil {
		p.interrupted = true
		return objects
	}
	s := work.Scan
	if work.Version == nil || s.To <= from || s.To+60*int64(len(work.Tail)) > to || s.Progress > now || slices.ContainsFunc(s.Objects, func(id acProblemObject) bool { return !slices.Contains(objects, id) }) {
		work = acObjectWork{}
	} else if now-s.Progress > 120 {
		// A paused prefix may still finish as a comparison pass, never
		// as final proof after downtime.
		if s.BeforeID != 0 && len(work.Complete) == 0 {
			work.Digest = ""
		} else {
			work = acObjectWork{}
		}
	}
	if len(work.Complete) != 0 {
		work.Paged = true // also fence a paused identity lookup or commit
	}
	for len(objects) > 0 && p.pages > 0 {
		if len(work.Scan.Objects) == 0 {
			work.Scan = acProblemScan{From: from, To: to, Objects: acObjectBatch(objects, counts, p.pages)}
			work.Version = make(acObjectVersion)
		}
		ok, err := m.acRefreshProblemObjects(ctx, now, from, to, &work, p, key)
		if err != nil {
			p.interrupted = true
			// Keep pages completed before a transient failure. No failed
			// attempt advances the source progress timestamp.
			if work.Scan.Progress == now && ctx.Err() == nil && !errors.Is(err, errWBConflict) {
				_ = m.acObjectCheckpoint(ctx, now, key, work)
			}
			return objects
		}
		if !ok {
			if m.acObjectCheckpoint(ctx, now, key, work) != nil {
				p.interrupted = true
				return objects
			}
			p.progress = true
			return objects
		}
		p.progress = true
		for _, id := range work.Scan.Objects {
			done[id] = true
		}
		objects = slices.DeleteFunc(objects, func(id acProblemObject) bool { return done[id] })
		work = acObjectWork{}
	}
	return objects
}

func (w *acProblemWindow) proves(subject string, end int64) bool {
	if w == nil || w.verified != end {
		return false
	}
	id, err := acProblemID(subject)
	return w.confirmed == nil || err == nil && w.confirmed[id]
}

// Aggregation and retry can span later source revisions. Recheck outstanding
// recoveries with spare pages before the optional sweep. No dispatch-side
// source reads. Unverified subjects keep their last sample timestamp.
func (m *Monitor) acRecheckOutbox(ctx context.Context, now int64, windows []*acProblemWindow, p *acProblemChecks) {
	end := acMinute(now)
	for _, w := range windows {
		from := end - int64(w.Width)*60
		if p.pages == 0 || w.Failed || w.End < end || p.covers(from, end) {
			continue
		}
		objects := make(map[acProblemObject]bool)
		for _, r := range w.rules {
			var subjects []string
			err := m.storeDB.WithContext(ctx).Raw(`SELECT e.subject FROM ac_delivery d JOIN ac_event e ON e.id=d.event
 JOIN ac_subject_state s ON s.rule=e.rule AND s.condition=e.condition AND s.subject=e.subject
 WHERE d.rule=? AND d.kind='recovery' AND d.state IN ('pending','leased') AND e.condition=? AND e.status='recovered'
 AND e.cycle=s.cycle AND s.active='' ORDER BY d.next_at,d.id LIMIT ?`, r.ID, r.Condition, acQueueLimit).Scan(&subjects).Error
			if err != nil {
				return
			}
			for _, subject := range subjects {
				if id, err := acProblemID(subject); err == nil {
					objects[id] = true
				}
			}
		}
		if len(objects) > 0 {
			w.current = make(map[acProblemObject]bool)
			m.acConfirmObjects(ctx, now, from, end, "outbox/"+w.recoveryKey(acProblemEpoch(m)), acSortedObjects(objects), p, w.current)
		}
	}
}

// The original broad pass preserves the shared projection. Once it spans
// ticks, its cursor cannot certify a negative decision on its own.
func (m *Monitor) acCheckRecovery(ctx context.Context, now int64, w *acProblemWindow, p *acProblemChecks, end int64) bool {
	key := w.recoveryKey(acProblemEpoch(m))
	s := w.recovery
	from := end - int64(w.Width)*60
	to := end
	live := end >= acMinute(now)-120 || end == w.Live
	if w.recovering() {
		live = s.Live
		if !s.Final && !p.scanned(s.From, s.To) && m.acScanProblemPages(ctx, now, key, s, &p.pages, p) != nil {
			return false
		}
		if !m.acFinishRecovery(ctx, now, w, p, s) {
			return false
		}
		to = from
	}
	for to > from {
		if s.From == s.To {
			for to > from && p.scanned(to-60, to) {
				to -= 60
			}
			if to == from {
				break
			}
			s = acProblemScan{From: to - 60, To: to, Target: end, Live: live, Objects: w.recovery.Objects}
			for s.From > from && !p.scanned(s.From-60, s.From) {
				s.From -= 60
			}
		}
		if m.acScanProblemPages(ctx, now, key, s, &p.pages, p) != nil {
			return false
		}
		p.mark(s)
		to = s.From
		s = acProblemScan{}
	}
	if !w.recovering() && !p.covers(from, end) {
		// The shared scan crossed a page boundary. Hand off to the same
		// durable object check used after a process restart.
		check := acProblemScan{From: from, To: end, Target: end, Live: live, Objects: w.recovery.Objects, Final: true, Progress: now}
		if p.pages == 0 {
			_ = m.acShortWrite(ctx, "problem_remaining", now, 500*time.Millisecond, func(tx *gorm.DB) error {
				return tx.Exec("INSERT OR REPLACE INTO ac_problem_scan VALUES(?,?,?,?)", m.cfg.AlertCenter.Environment, key, wbJSON(check), now).Error
			})
			return false
		}
		if !m.acFinishRecovery(ctx, now, w, p, check) {
			return false
		}
	}
	w.verified = end
	if live {
		w.Live = end
	}
	return true
}

func (m *Monitor) acVerifyRecoveries(ctx context.Context, now int64, windows []*acProblemWindow, p *acProblemChecks, in *acInputs) {
	// Each outstanding checkpoint owns one of the four pages. Spend spare
	// pages on the oldest target without taking the other counter's turn.
	pending := make([]*acProblemWindow, 0, len(windows))
	for _, w := range windows {
		if w.recovering() {
			pending = append(pending, w)
		}
	}
	slices.SortFunc(pending, func(a, b *acProblemWindow) int { return cmp.Compare(a.First, b.First) })
	for i, w := range pending {
		reserve := len(pending) - i - 1
		p.pages -= reserve
		if !m.acCheckRecovery(ctx, now, w, p, w.First) {
			w.Wait = w.First
		}
		p.pages += reserve
	}
	for _, w := range windows {
		if w.Failed || w.recovering() {
			continue
		}
		for end := w.First; end <= w.End; end += 60 {
			from := end - int64(w.Width)*60
			if !in.acRangeReady(from, end) {
				break
			}
			if p.covers(from, end) {
				continue
			}
			objects, err := m.acRecoverySubjects(ctx, w, end)
			if err != nil {
				w.Wait = end
				break
			}
			if len(objects) > 0 {
				w.recovery.Objects = objects
				if !m.acCheckRecovery(ctx, now, w, p, end) {
					w.Wait = end
				}
				// Re-evaluate later boundaries against the resulting cycle,
				// not the still-active state from before this transition.
				break
			}
		}
	}
}

func (in *acInputs) acRangeReady(from, end int64) bool {
	for _, s := range in.Unchecked {
		if s.To > from && s.From < end {
			return false
		}
	}
	return true
}

// Spend only spare pages on recent corrections and a backward sweep.
// Neither the sweep nor a change in window length can replace an edge cursor.
func (m *Monitor) acSweepProblems(ctx context.Context, now, from, to int64, p *acProblemChecks, pages int, in *acInputs) error {
	key := "verify/sweep/" + acProblemEpoch(m)
	prev, err := acLoadProblemScan(m.storeDB.WithContext(ctx), m.cfg.AlertCenter.Environment, key, now)
	if err != nil {
		return err
	}
	s := prev
	if s.From == s.To || s.To <= from {
		if pages == 0 {
			return nil
		}
		end := to
		if prev.From > from && prev.From < to {
			end = prev.From
		}
		s = p.portion(from, end, true)
		if s.From == s.To {
			s = p.portion(from, to, true)
		}
		if s.From == s.To || p.counts[s.From] > pages*logChainMaxLimit {
			return nil
		}
	}
	if p.scanned(s.From, s.To) {
		return nil
	}
	if m.acScanProblemPages(ctx, now, key, s, &pages, p) != nil {
		in.Unchecked = append(in.Unchecked, s)
	} else {
		p.mark(s)
	}
	return nil
}

func (m *Monitor) acProjectProblems(ctx context.Context, now int64, rules []acRule, in *acInputs) error {
	epoch := acProblemEpoch(m)
	if epoch == "" {
		return errWBInvalid
	}
	db := m.storeDB.WithContext(ctx)
	windows, err := m.acProblemWindows(db, now, rules, in)
	if err != nil {
		return err
	}
	in.Unchecked = nil
	pages := 4
	reserved := 0
	backlog := false
	for _, w := range windows {
		if w.recovering() {
			reserved++
		}
		backlog = backlog || w.backlog
	}
	pages -= reserved
	p := &acProblemChecks{checked: map[int64]bool{}, counts: map[int64]int{}}
	if reserved > 0 || m.acHasProblemOutbox(db, rules) {
		p.sealed = make(map[int64]acLiveMinute)
	}
	for i, w := range windows {
		if w.Failed {
			continue
		}
		key := epoch
		if i < len(windows)-1 {
			key = "live/" + strconv.Itoa(w.Width) + "/" + epoch
		}
		w.key = key
		s, err := m.acScanStart(db, now, key, w)
		if err != nil {
			w.Failed = true
			continue
		}
		if s.From < s.To {
			// With an outstanding check, pack the adjacent edge of a
			// two-minute counter into the live read. Two 201-row minutes
			// take three pages together instead of four separate pages.
			// Never extend a continuation or replace a pending edge.
			if backlog && w.Width == 2 && w.First == acMinute(now) && !w.backlog && s.From == w.First-60 && s.To == w.First && s.BeforeID == 0 {
				s.From -= 60
			}
			// Reserve one page for the shorter window's last eligible
			// minute when an older backfill could otherwise starve it.
			reserve := 0
			if i > 0 && windows[0].Width > 1 && !windows[0].Failed && windows[0].End == acMinute(now) && pages > 1 {
				reserve = 1
			}
			left := pages - reserve
			err = m.acScanProblemPages(ctx, now, key, s, &left, p)
			pages = left + reserve
			if err != nil {
				w.Failed = true
				continue
			}
			p.mark(s)
			if s.Live {
				w.Live = w.End
				w.page = w.End
			}
		}
	}
	if err := m.acProblemCheck(ctx, now, windows, p, pages, in); err != nil {
		return err
	}
	in.checked = p
	p.pages += reserved
	m.acVerifyRecoveries(ctx, now, windows, p, in)
	m.acRecheckOutbox(ctx, now, windows, p)
	if err := m.acRememberProblemMinutes(ctx, now, windows, p, in); err != nil {
		return err
	}
	// When the initial multi-page read finishes with spare pages,
	// prefetch the newly sealed tail. Keep evaluation pinned to the
	// original boundary; even a failed prefetch cannot revoke that read.
	if len(windows) == 1 && !windows[0].Failed && windows[0].End < acMinute(now) && p.pages > 0 {
		m.acPrefetchProblemTail(ctx, now, windows[0], p)
	}
	if len(in.Unchecked) > 0 || p.from == acMinute(now) {
		return nil
	}
	for _, w := range windows {
		if w.Wait != 0 || w.verified != 0 || len(w.current) > 0 {
			return nil
		}
	}
	return m.acSweepProblems(ctx, now, p.from, acMinute(now), p, p.pages, in)
}

// Aggregation/retry work can outlive the recovery cursor. Its subsequent
// passes also need the intervening live minutes, without extra source reads.
func (m *Monitor) acHasProblemOutbox(db *gorm.DB, rules []acRule) bool {
	for _, r := range rules {
		var pending bool
		if err := db.Raw("SELECT EXISTS(SELECT 1 FROM ac_delivery WHERE rule=? AND state IN ('pending','leased') AND kind='recovery')", r.ID).Scan(&pending).Error; err == nil && pending {
			return true
		}
	}
	return false
}

func (m *Monitor) acPrefetchProblemTail(ctx context.Context, now int64, w *acProblemWindow, p *acProblemChecks) {
	latest, from := acMinute(now), w.End
	if w.Live != w.End {
		// After a long recovery the four-window evaluator can still be
		// behind while projections are current. Only fill the adjacent
		// sealed minute, never jump over an outage or move the rule cursor.
		if p.pages != 4 || latest-from > 3600 || w.Wait != 0 {
			return
		}
		var n int64
		if err := m.storeDB.WithContext(ctx).Table("ac_problem_minute").
			Where("env=? AND epoch=? AND bucket>=? AND bucket<?", m.cfg.AlertCenter.Environment, acProblemEpoch(m), from-60, latest).
			Count(&n).Error; err != nil || n != (latest-from)/60 {
			return
		}
		from = latest - 60
	}
	end := min(latest, from+240)
	tail := acProblemScan{From: from, To: end, Target: end, Live: end == latest}
	_ = m.acScanProblemPages(ctx, now, w.key, tail, &p.pages, p)
}

func (m *Monitor) acScanProblemPages(ctx context.Context, now int64, key string, s acProblemScan, pages *int, p *acProblemChecks) error {
	env, epoch := m.cfg.AlertCenter.Environment, acProblemEpoch(m)
	p.lastPaged = s.BeforeID != 0
	// Persist a zero-page decision as work, not a completed cursor. Never
	// refresh the liveness of an existing continuation just for waiting.
	if *pages == 0 && s.BeforeID == 0 {
		err := m.acShortWrite(ctx, "problem_pending", now, 500*time.Millisecond, func(tx *gorm.DB) error {
			return tx.Exec("INSERT INTO ac_problem_scan VALUES(?,?,?,?) ON CONFLICT(env,epoch) DO UPDATE SET body=excluded.body,updated=excluded.updated WHERE body<>excluded.body", env, key, wbJSON(s), now).Error
		})
		return errors.Join(errWBLimit, err)
	}
	var hashes acLiveHashes
	if p.sealed != nil && s.BeforeID == 0 && !strings.HasPrefix(key, "verify/") {
		hashes = make(acLiveHashes)
	}
	for *pages > 0 {
		*pages -= 1
		scope := logChainScope{FromTs: s.From, ToTs: s.To, BeforeTs: s.BeforeTs, BeforeID: s.BeforeID, Limit: logChainMaxLimit}
		rows, more, err := m.acReadProblemPage(ctx, scope, nil, nil, nil, hashes)
		p.lastPaged = p.lastPaged || more
		if err != nil {
			p.interrupted = true
			if s.BeforeID == 0 {
				saveErr := m.acShortWrite(ctx, "problem_retry", now, 500*time.Millisecond, func(tx *gorm.DB) error {
					return tx.Exec("INSERT OR REPLACE INTO ac_problem_scan VALUES(?,?,?,?)", env, key, wbJSON(s), now).Error
				})
				return errors.Join(err, saveErr)
			}
			return err
		}
		if err = s.appendPage(rows, more); err != nil {
			p.interrupted = true
			return err
		}
		s.Progress = now
		body := wbJSON(s)
		if len(body) > 4<<20 {
			p.interrupted = true
			return errors.New("problem projection overflow")
		}
		err = m.acShortWrite(ctx, "problem_minutes", now, 500*time.Millisecond, func(tx *gorm.DB) error {
			if more {
				return tx.Exec("INSERT OR REPLACE INTO ac_problem_scan VALUES(?,?,?,?)", env, key, body, now).Error
			}
			if !strings.HasPrefix(key, "verify/") {
				if err := tx.Exec("DELETE FROM ac_problem_minute WHERE rowid IN (SELECT rowid FROM ac_problem_minute WHERE env=? AND bucket<? ORDER BY bucket LIMIT 120)", env, min(now-7200, s.From)).Error; err != nil {
					return err
				}
				if err := tx.Exec("DELETE FROM ac_problem_scan WHERE env=? AND updated<?", env, now-7200).Error; err != nil {
					return err
				}
			}
			seen := map[int64]bool{}
			for _, minute := range s.Minutes {
				for _, v := range minute.Rows {
					for _, id := range v.IDs {
						seen[id] = true
					}
				}
				if err := tx.Exec("INSERT INTO ac_problem_minute VALUES(?,?,?,?) ON CONFLICT(env,epoch,bucket) DO UPDATE SET body=excluded.body WHERE body<>excluded.body", env, epoch, minute.Bucket, wbJSON(minute.Rows)).Error; err != nil {
					return err
				}
			}
			if err := acRelocateProblemIDs(tx, env, epoch, s.From, s.To, acMinute(now), seen, nil); err != nil {
				return err
			}
			if strings.HasPrefix(key, "verify/") {
				next := acProblemScan{From: s.From, To: s.From}
				if strings.HasPrefix(key, "verify/recovery/") {
					// Crash-safe handoff: a crash before publication must
					// resume verification, even if the last page was empty.
					next = acProblemScan{From: s.From, To: s.To, Target: s.Target, Objects: s.Objects, Live: s.Live, Progress: now, Final: true}
				}
				return tx.Exec("INSERT OR REPLACE INTO ac_problem_scan VALUES(?,?,?,?)", env, key, wbJSON(next), now).Error
			}
			return tx.Exec("DELETE FROM ac_problem_scan WHERE env=? AND epoch=?", env, key).Error
		})
		if err != nil {
			p.interrupted = true
			return err
		}
		p.progress = true
		if !more {
			if hashes != nil {
				for _, b := range s.Minutes {
					p.sealed[b.Bucket] = acLiveMinute{b, hashes[b.Bucket]}
				}
			}
			return nil
		}
	}
	return errWBLimit
}

func (m *Monitor) acReadProblems(db *gorm.DB, end int64, minutes int) ([]acProblemCount, error) {
	return acProblemBuckets(db, m.cfg.AlertCenter.Environment, acProblemEpoch(m), end, minutes)
}

func acProblemBuckets(db *gorm.DB, env, epoch string, end int64, minutes int) ([]acProblemCount, error) {
	timeline, err := acProblemTimeline(db, env, epoch, end, minutes)
	if err != nil {
		return nil, err
	}
	var all []acProblemCount
	for _, rows := range timeline {
		all = append(all, rows...)
	}
	return all, nil
}

func acProblemTimeline(db *gorm.DB, env, epoch string, end int64, minutes int) ([][]acProblemCount, error) {
	var buckets []struct {
		Bucket int64
		Body   string
	}
	from := end - int64(minutes)*60
	err := db.Table("ac_problem_minute").Select("bucket,body").Where("env=? AND epoch=? AND bucket>=? AND bucket<?", env, epoch, from, end).Order("bucket").Find(&buckets).Error
	if err != nil {
		return nil, err
	}
	if len(buckets) != minutes {
		return nil, fmt.Errorf("problem minutes %d/%d ending %d: %w", len(buckets), minutes, end, errWBConflict)
	}
	all := make([][]acProblemCount, 0, minutes)
	seen := map[int64]bool{}
	for i, b := range buckets {
		var values []acProblemCount
		if b.Bucket != from+int64(i)*60 || json.Unmarshal([]byte(b.Body), &values) != nil {
			return nil, errWBConflict
		}
		for _, v := range values {
			if v.Count <= 0 || len(v.IDs) != v.Count {
				return nil, errWBConflict
			}
			for _, id := range v.IDs {
				if id <= 0 || seen[id] {
					return nil, errWBConflict
				}
				seen[id] = true
			}
		}
		all = append(all, values)
	}
	return all, nil
}

// An opening from catch-up belongs to the current incident only if that
// exact subject (owner AND reason) stayed above threshold at every boundary.
// Never bridge a gap, or use a later incident to authorize an earlier one.
func acContinuingHits(db *gorm.DB, env, epoch string, r acRule, through, end int64) (map[string]bool, error) {
	if through > end || end-through > 3600 || r.Window < 1 || r.Window > 60 || through%60 != 0 {
		return nil, errWBInvalid
	}
	timeline, err := acProblemTimeline(db, env, epoch, end, r.Window+int((end-through)/60))
	if err != nil {
		return nil, err
	}
	counts := map[string]int{}
	hits := map[string]bool{}
	for i, rows := range timeline {
		for _, v := range rows {
			counts[v.subject(r.Group)] += v.Count
		}
		if i+1 == r.Window {
			for key, n := range counts {
				if key != "" && n >= r.Threshold {
					hits[key] = true
				}
			}
		}
		if i >= r.Window {
			for _, v := range timeline[i-r.Window] {
				key := v.subject(r.Group)
				counts[key] -= v.Count
				if counts[key] < r.Threshold {
					delete(hits, key)
				}
			}
		}
	}
	return hits, nil
}

type acImpact struct {
	Count, Rank int
	Label       string
	Lines       []string
	Counts      map[string]int
}

func acObjectName(id int64, name string) string {
	if id <= 0 {
		return "未知"
	}
	v := strconv.FormatInt(id, 10)
	if name != "" && name != "未知" {
		v += " " + name
	}
	return v
}
func (v acProblemCount) subject(group string) string {
	switch group {
	case "channel":
		if v.Channel > 0 {
			return "渠道 " + strconv.FormatInt(v.Channel, 10) + " / " + v.Reason
		}
	case "customer":
		if v.Customer > 0 {
			return "客户 " + strconv.FormatInt(v.Customer, 10) + " / " + v.Reason
		}
	default:
		return v.Reason
	}
	return ""
}

func acProblemHits(r acRule, rows []acProblemCount) map[string]bool {
	counts := make(map[string]int)
	hits := make(map[string]bool)
	for _, row := range rows {
		key := row.subject(r.Group)
		if key == "" {
			continue
		}
		counts[key] += row.Count
		if counts[key] >= r.Threshold {
			hits[key] = true
		}
	}
	return hits
}

func acProblems(r acRule, items []acProblemCount, ranking map[string]int, epoch string, from, end int64) acBatch {
	groups := map[string]*acImpact{}
	for _, v := range items {
		key := v.subject(r.Group)
		if key == "" || r.Group == "rank" && (ranking[key] == 0 || ranking[key] > r.Threshold) {
			continue
		}
		if groups[key] == nil {
			groups[key] = &acImpact{Label: v.Label, Rank: ranking[v.Reason], Counts: map[string]int{}}
		}
		x := groups[key]
		x.Count += v.Count
		line := fmt.Sprintf("渠道 %s / 分组 %s / 客户 %s / 模型 %s", acObjectName(v.Channel, v.ChannelName), v.Group, acObjectName(v.Customer, v.CustomerName), v.Model)
		if x.Counts[line] == 0 {
			x.Lines = append(x.Lines, line)
		}
		x.Counts[line] += v.Count
	}
	b := acBatch{Status: "ok", Epoch: epoch, Through: end}
	for key, x := range groups {
		hit := x.Count >= r.Threshold
		dimension, _, _ := strings.Cut(key, " / ")
		label := fmt.Sprintf("%s · %s · %d 分钟 %d 次，阈值 %d 次", dimension, x.Label, r.Window, x.Count, r.Threshold)
		slices.Sort(x.Lines)
		lines := make([]string, 0, 9)
		for _, s := range x.Lines[:min(len(x.Lines), 8)] {
			lines = append(lines, fmt.Sprintf("%s · %d 次", s, x.Counts[s]))
		}
		if len(x.Lines) > 8 {
			lines = append(lines, fmt.Sprintf("仅列出 8 项，共 %d 组实际关联", len(x.Lines)))
		}
		if r.Group == "rank" {
			hit = true
			label = fmt.Sprintf("%s · 默认首屏第 %d 名，前 %d 名触发，%d 条", x.Label, x.Rank, r.Threshold, x.Count)
		}
		b.Facts = append(b.Facts, acFact{Subject: key, Stamp: end, Through: end, Hit: hit, Evidence: acEvidence(label, from, lines)})
	}
	slices.SortFunc(b.Facts, func(x, y acFact) int { return strings.Compare(x.Subject, y.Subject) })
	b.Position = acRevision(b.Facts)
	return b
}
func (m *Monitor) acProblemBatch(ctx context.Context, r acRule, now time.Time, in *acInputs) acBatch {
	epoch := acProblemEpoch(m)
	if epoch == "" {
		return acBatch{Status: "缺少来源标识"}
	}
	if r.Group == "rank" {
		from := customerHealthDayStart(now.Unix())
		scope := logChainScope{FromTs: from, ToTs: now.Unix() + 1, Limit: 100, Anomaly: anomalyErrAnom}
		rows, more, err := m.acProblemPage(ctx, scope)
		if err != nil {
			return acBatch{Status: "默认首屏读取或补全失败"}
		}
		return acRankPage(r, rows, scope, more, epoch)
	}
	w := in.Problems[r.Window]
	if in.ProjectionError || w != nil && w.Failed {
		return acBatch{Status: "分钟读取未完成，等待续读"}
	}
	latest := acMinute(now.Unix())
	db := m.storeDB.WithContext(ctx)
	var end int64
	if err := db.Raw("SELECT coalesce(max(bucket)+60,0) FROM ac_problem_minute WHERE env=? AND epoch=? AND bucket<?", m.cfg.AlertCenter.Environment, epoch, latest).Scan(&end).Error; err != nil {
		return acBatch{Status: "分钟覆盖读取失败"}
	}
	if w != nil {
		end = min(end, w.End)
	}
	if in.ProblemEnd > 0 {
		end = min(end, in.ProblemEnd)
	}
	if end <= 0 || w == nil && end < latest-120 || end <= r.Effective && r.Effective > 0 {
		return acBatch{Status: "完整分钟积累中或水位滞后"}
	}
	// An unfinished edge for another counter cannot invalidate this
	// counter's complete, target-specific recovery proof.
	if (w == nil || w.verified != end) && !in.acRangeReady(end-int64(r.Window)*60, end) {
		return acBatch{Status: "分钟复核未完成，等待续读"}
	}
	if w != nil && w.Wait > 0 && w.Wait <= end {
		return acBatch{Status: acRecoveryPending}
	}
	rows, err := m.acReadProblems(db, end, r.Window)
	if err != nil {
		return acBatch{Status: "完整分钟积累中或覆盖缺失"}
	}
	return acProblems(r, rows, nil, epoch, end-int64(r.Window)*60, end)
}

// Preview never advances the durable scan. Prefer the published range; for
// an unsaved window use at most one shared, bounded read for both counters.
func (m *Monitor) acPreviewProblems(ctx context.Context, r acRule, now time.Time, s *acProblemScan) acBatch {
	epoch := acProblemEpoch(m)
	invalid := acBatch{Status: "试算分钟覆盖不足，启用后按页积累"}
	if epoch == "" || s.To <= 0 {
		return invalid
	}
	if len(s.Minutes) == 0 {
		if _, err := m.acReadProblems(m.storeDB.WithContext(ctx), s.To, int((s.To-s.From)/60)); err == nil {
			return m.acProblemBatch(ctx, r, now, &acInputs{})
		}
		for i := 0; i < 4; i++ {
			rows, more, err := m.acProblemPage(ctx, logChainScope{FromTs: s.From, ToTs: s.To, BeforeTs: s.BeforeTs, BeforeID: s.BeforeID, Limit: logChainMaxLimit})
			if err != nil || s.appendPage(rows, more) != nil || more && i == 3 {
				s.To = 0
				return invalid
			}
			if !more {
				break
			}
		}
	}
	from := s.To - 60*int64(r.Window)
	var items []acProblemCount
	for _, b := range s.Minutes {
		if b.Bucket >= from {
			items = append(items, b.Rows...)
		}
	}
	return acProblems(r, items, nil, epoch, from, s.To)
}

func acRankPage(r acRule, rows []LogChainRow, scope logChainScope, more bool, epoch string) acBatch {
	if len(rows) > 100 {
		rows = rows[:100]
		more = true
	}
	seen := map[int64]bool{}
	var items []acProblemCount
	for _, row := range rows {
		if row.ID <= 0 || seen[row.ID] {
			return acBatch{Status: "默认首屏身份不完整"}
		}
		seen[row.ID] = true
		if row.Type == 5 || len(row.AnomalyTags) > 0 {
			items = append(items, acProblemCount{acProblemOf(row), 1, []int64{row.ID}})
		}
	}
	br := computeLogChainBlastRadiusForScope(rows, scope, more)
	rank := map[string]int{}
	for i, item := range br.Reasons.Items {
		rank[wbDigest("ac-reason/v1", item.Reason)] = i + 1
	}
	return acProblems(r, items, rank, epoch, scope.FromTs, scope.ToTs-1)
}
