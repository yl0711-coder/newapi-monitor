package monitor

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/yl0711-coder/newapi-monitor/internal/exportcenter"
)

const (
	portalExportChunkRows = 5000 // rows per saved step
	portalExportReadRows  = 1000 // rows per query
	portalExportStepTime  = 25 * time.Second
	portalExportMinWindow = 60 // seconds
)

// portalExportSpec fixes an export when it is requested: who, what, and the
// newest record. A nil claim leaves that domain out.
type portalExportSpec struct {
	Main    *portalExportClaim `json:"main,omitempty"`
	MainIDs []int64            `json:"main_ids,omitempty"`
	HK      *portalExportClaim `json:"hk,omitempty"`
	HKIDs   []int64            `json:"hk_ids,omitempty"`
	Start   int64              `json:"start"`
	Bill    bool               `json:"bill,omitempty"`
	// An issued bill of the bill page instead of records.
	Period      string `json:"period,omitempty"`
	Publication string `json:"publication,omitempty"`
}

type portalExportCursor struct {
	Main   logPageCursor `json:"main"`
	Floor  int64         `json:"floor,omitempty"` // main records from here on are done
	Window int64         `json:"window,omitempty"`
	HK     logPageCursor `json:"hk"`
}

type portalExportSource struct{ m *Monitor }

func portalExportSpecOf(t exportcenter.Task) (s portalExportSpec, from, to int64, err error) {
	if err = json.Unmarshal(t.Spec, &s); err != nil {
		return s, 0, 0, err
	}
	end := int64(0)
	for _, c := range []*portalExportClaim{s.Main, s.HK} {
		if c != nil {
			end = c.ToTs
		}
	}
	if end == 0 {
		return s, 0, 0, errors.New("export covers no domain")
	}
	from = s.Start + int64(t.Part)*86400
	return s, from, min(from+86400, end), nil
}

// Authorize requires every member of the export to still belong to the
// customer. Members who joined later are not part of it.
func (s portalExportSource) Authorize(ctx context.Context, t exportcenter.Task) error {
	var spec portalExportSpec
	if err := json.Unmarshal(t.Spec, &spec); err != nil {
		return err
	}
	if spec.Period != "" {
		_, err := s.m.portalStatementOf(ctx, t.GroupID, spec)
		return err
	}
	return s.m.portalExportAllowed(ctx, t.GroupID, spec)
}

func (m *Monitor) portalExportAllowed(ctx context.Context, gid int64, spec portalExportSpec) error {
	if _, err := m.loadPortalHKAuthorization(ctx, gid); err != nil { // the account itself, for either domain
		if portalBillAuthorizationError(err) == errPortalBillAuthUnavailable { //nolint:errorlint // returned as is
			return err
		}
		return exportcenter.ErrRevoked
	}
	if spec.Main != nil {
		tracked, err := m.portalTrackedMembersForUsageRead(ctx, gid)
		if err != nil {
			return err
		}
		if !containsAll(idsOf(tracked), spec.MainIDs) {
			return exportcenter.ErrRevoked
		}
	}
	if spec.HK != nil {
		members, err := m.portalHKMembers(ctx, gid)
		if err != nil {
			return err
		}
		if !containsAll(portalHKIDs(members), spec.HKIDs) {
			return exportcenter.ErrRevoked
		}
	}
	return nil
}

func containsAll(have, want []int64) bool {
	return !slices.ContainsFunc(want, func(id int64) bool { return !slices.Contains(have, id) })
}

func (s portalExportSource) Read(ctx context.Context, t exportcenter.Task) (exportcenter.Page, error) {
	spec, from, to, err := portalExportSpecOf(t)
	if err != nil {
		return exportcenter.Page{}, err
	}
	if spec.Bill && t.Part == len(t.Parts)-1 {
		return portalBillSummaryPage(ctx, t)
	}
	var cur portalExportCursor
	if t.Cursor != nil {
		if err := json.Unmarshal(t.Cursor, &cur); err != nil {
			return exportcenter.Page{}, err
		}
	}
	var sources []*portalLogSource
	if spec.Main != nil {
		sources = append(sources, s.m.portalWindowSource(*spec.Main, spec.MainIDs, from, to, &cur, spec.Bill))
	}
	if spec.HK != nil {
		claim := *spec.HK
		claim.FromTs, claim.ToTs = from, to
		members, err := s.m.portalHKMembers(ctx, t.GroupID)
		if err != nil {
			return exportcenter.Page{}, err
		}
		members = slices.DeleteFunc(members, func(u HKTrackedUser) bool { return !slices.Contains(spec.HKIDs, u.UserID) })
		sources = append(sources, s.m.portalHKSource(claim, members, cur.HK))
	}
	defer func() {
		for _, x := range sources {
			if x.close != nil {
				x.close()
			}
		}
	}()
	return portalExportPage(ctx, sources, &cur, t.Cursor == nil, spec.Bill)
}

func portalExportPage(ctx context.Context, sources []*portalLogSource, cur *portalExportCursor, first, bill bool) (exportcenter.Page, error) {
	var (
		p   exportcenter.Page
		out bytes.Buffer
		w   = csv.NewWriter(&out)
		sum = portalBillSums{}
	)
	header := portalCSVHeader()
	if bill {
		header = portalBillHeader()
	}
	write := func(fields []string, domain string) error {
		if len(sources) > 1 {
			fields = slices.Insert(slices.Clone(fields), 2, domain)
		}
		return w.Write(fields)
	}
	if first {
		out.WriteString("\xEF\xBB\xBF") // Excel reads the file as UTF-8
		if err := write(header, "域名"); err != nil {
			return p, err
		}
	}
	end := time.Now().Add(portalExportStepTime)
	for p.Rows < portalExportChunkRows && !p.Done {
		var next *portalLogSource
		for _, s := range sources {
			if err := s.fill(ctx, portalExportReadRows); err != nil {
				return p, err
			}
			if len(s.buf) > 0 && (next == nil || s.buf[0].at > next.buf[0].at) {
				next = s
			}
		}
		if next == nil {
			p.Done = true
			break
		}
		r := next.buf[0]
		next.buf = next.buf[1:]
		if r.bill != nil && r.bill.hidden {
			p.Hidden++
		} else if err := write(r.fields, next.domain); err != nil {
			return p, err
		}
		if r.bill != nil {
			sum.add(r.bill, r.quota)
		}
		p.Rows++
		if next.domain == portalMainDomain {
			p.Amount += r.quota
			cur.Main = r.pos
		} else {
			cur.HK = r.pos
		}
		if len(next.buf) == 0 && time.Now().After(end) {
			break // keep what a slow source gave so far
		}
	}
	for _, s := range sources {
		if s.domain == portalMainDomain && len(s.buf) > 0 {
			cur.Floor = s.buf[0].at + 1 // the next step reads the rest again
		}
	}
	w.Flush()
	if err := w.Error(); err != nil {
		return p, err
	}
	p.CSV = out.Bytes()
	if len(sum) > 0 {
		note, err := json.Marshal(sum.lines())
		if err != nil {
			return p, err
		}
		p.Note = note
	}
	next, err := json.Marshal(cur)
	p.Next = next
	return p, err
}

// portalSourceSlow reports a query that ran out of time and may pass over a
// shorter period.
func portalSourceSlow(ctx context.Context, err error) bool {
	var my *mysql.MySQLError
	return err != nil && ctx.Err() == nil && (errors.Is(err, context.DeadlineExceeded) || errors.As(err, &my) && (my.Number == 3024 || my.Number == 1317))
}

// portalWindowSource reads the main site back in time, a window at a time. A
// day of a large customer is too much for one query on the replica.
func (m *Monitor) portalWindowSource(claim portalExportClaim, ids []int64, from, to int64, cur *portalExportCursor, bill bool) *portalLogSource {
	if cur.Window == 0 {
		cur.Window = 3600
	}
	if cur.Floor == 0 {
		cur.Floor = to
	}
	pos := cur.Main
	pos.HasUpper, pos.UpperID = true, claim.StartCursor
	hi := cur.Floor // everything at or after it is read, or follows pos
	if pos.HasBefore {
		hi = min(hi, pos.BeforeCreatedAt+1)
	}
	return &portalLogSource{domain: portalMainDomain, done: len(ids) == 0,
		read: func(ctx context.Context, limit int) ([]portalLogRecord, bool, error) {
			for hi > from {
				lo := max(from, hi-cur.Window)
				began := time.Now()
				rows, err := m.queryGroupLogsForExportCursor(ctx, ids, lo, hi, claim.MemberUID, claim.LogType, claim.Model, claim.Group,
					claim.TokenName, claim.DetailKw, claim.RequestID, pos, limit)
				took := time.Since(began)
				if portalSourceSlow(ctx, err) && cur.Window > portalExportMinWindow {
					cur.Window = max(cur.Window/4, portalExportMinWindow)
					continue
				}
				if err != nil {
					return nil, false, err
				}
				if err := portalExportRest(ctx, took); err != nil {
					return nil, false, err
				}
				if len(rows) < limit { // the window is finished
					hi, cur.Floor = lo, lo
					if took < time.Second {
						cur.Window = min(cur.Window*2, 86400)
					}
				} else {
					hi = min(hi, rows[len(rows)-1].CreatedAt+1)
				}
				out := make([]portalLogRecord, len(rows))
				for i, r := range rows {
					pos = logCursorAfterRow(r, pos)
					out[i] = portalLogRecord{at: r.CreatedAt, pos: pos, quota: r.billingQuota}
					if !bill {
						out[i].fields = portalCSVRecord(r)
					} else if out[i].fields, out[i].bill, err = portalBillLineOf(r); err != nil {
						return nil, false, err
					}
				}
				if len(out) > 0 {
					return out, hi > from, nil
				}
			}
			return nil, false, nil
		}}
}

// portalExportRest leaves the replica to others for as long as it just worked.
func portalExportRest(ctx context.Context, took time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(min(took, 2*time.Second)):
		return nil
	}
}

// Verify counts the day again with separate queries.
func (s portalExportSource) Verify(ctx context.Context, t exportcenter.Task, rows, amount int64) error {
	spec, from, to, err := portalExportSpecOf(t)
	if err != nil {
		return err
	}
	if spec.Bill && t.Part == len(t.Parts)-1 {
		return nil // adds up days that are verified already
	}
	var n, quota int64
	if spec.Main != nil {
		if n, quota, err = s.m.countExportDay(ctx, *spec.Main, spec.MainIDs, from, to); err != nil {
			return err
		}
	}
	if spec.HK != nil {
		claim := *spec.HK
		claim.FromTs, claim.ToTs = from, to
		count := claim
		if err := s.m.countPortalHKUpTo(ctx, spec.HKIDs, &count, claim.StartCursor); err != nil {
			return err
		}
		n += count.Total
	}
	if n != rows || quota != amount {
		return fmt.Errorf("%w: rows %d/%d amount %d/%d", exportcenter.ErrMismatch, rows, n, amount, quota)
	}
	return nil
}

func (m *Monitor) countExportDay(ctx context.Context, claim portalExportClaim, ids []int64, from, to int64) (rows, quota int64, err error) {
	if len(ids) == 0 {
		return 0, 0, nil
	}
	window := int64(3600)
	for lo := from; lo < to; {
		hi := min(lo+window, to)
		n, q, took, err := m.countExportWindow(ctx, claim, ids, lo, hi)
		if portalSourceSlow(ctx, err) && window > portalExportMinWindow {
			window = max(window/4, portalExportMinWindow)
			continue
		}
		if err != nil {
			return 0, 0, err
		}
		rows, quota, lo = rows+n, quota+q, hi
		if took < time.Second {
			window = min(window*2, 86400)
		}
		if err := portalExportRest(ctx, took); err != nil {
			return 0, 0, err
		}
	}
	return rows, quota, nil
}

func (m *Monitor) countExportWindow(ctx context.Context, claim portalExportClaim, ids []int64, lo, hi int64) (rows, quota int64, took time.Duration, err error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := m.acquireUsageExportGate(ctx); err != nil {
		return 0, 0, 0, err
	}
	defer m.releaseUsageExportGate()
	where, args := m.logFilterWhere(ids, lo, hi, claim.MemberUID, claim.LogType, claim.Model, claim.Group, claim.TokenName, claim.DetailKw, claim.RequestID)
	began := time.Now()
	err = m.prodDB.QueryRowContext(ctx, "SELECT /*+ MAX_EXECUTION_TIME(8000) */ COUNT(*), COALESCE(SUM(quota),0) FROM "+
		m.logSourceClause(ids, claim.MemberUID, claim.Model, claim.Group, claim.TokenName, claim.RequestID)+" WHERE "+where+" AND id <= ?",
		append(args, claim.StartCursor)...).Scan(&rows, &quota)
	return rows, quota, time.Since(began), err
}

// newestLogID ends an export: records written later stay out.
func (m *Monitor) newestLogID(ctx context.Context) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var id sql.NullInt64
	err := m.prodDB.QueryRowContext(ctx, "SELECT MAX(id) FROM logs").Scan(&id)
	return id.Int64, err
}

// portalExportDays names one file per Beijing day, oldest first.
func portalExportDays(prefix string, start, end int64) []string {
	var days []string
	for t := start; t < end; t += 86400 {
		days = append(days, prefix+"-"+portalExportDay(t)+".csv")
	}
	return days
}

// portalExportRange returns the days of an export for its title.
func portalExportRange(start, end int64) string {
	day := func(t int64) string { return time.Unix(t, 0).In(usageCST).Format("2006-01-02") }
	if day(start) == day(end-1) {
		return day(start)
	}
	return day(start) + " 至 " + day(end-1) + "（" + strconv.FormatInt((end-start+86399)/86400, 10) + " 天）"
}
