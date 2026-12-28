//go:build unix

package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math/big"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/yl0711-coder/newapi-monitor/internal/finance/margin"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source/recon"
)

// ErrEarningsOverlap means one customer would be counted for two agencies in the
// same month. The earlier agency has to be recalculated first.
var ErrEarningsOverlap = errors.New("customer already counted for another agency this month")

// ErrEarningsUnready means the month has no finalized close, or the agency has
// no saved configuration. It is not a zero amount.
var ErrEarningsUnready = errors.New("monthly earnings prerequisites are not ready")

const earningsActor, earningsAdopt = "monitor.earnings", "earnings.adopt"

type rowsQueryer interface {
	queryer
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

type EarningsGroup struct {
	DirectoryEpoch                string
	GroupID, Revision, RecordedAt int64
}

// EarningsPlan is one rule with its customers from Monitor's management page:
// the current ones when a manager recalculates a month, or the ones in force
// when the close was adopted for the automatic first result.
type EarningsPlan struct {
	AgencyID, Method  string // Method "" means that no commission rule is agreed.
	RateBPS, Revision int64
	Groups            []EarningsGroup
}

// EarningsCustomer comes from the trusted Monitor directory, never from HTTP.
type EarningsCustomer struct {
	DirectoryEpoch, Name string
	GroupID              int64
}
type EarningsWork struct {
	AgencyID, Month string
	First           bool
}
type EarningsItem struct {
	ID, Name, CostStatus              string
	GroupID, RevenueMicro             int64
	CostMicro, ProfitMicro, Estimated *int64
	AsOf                              int64 // Computation time of an open month; 0 when finalized.
	Unruled                           bool  // No commission rule: Estimated is absent, not pending.
}
type EarningsEvent struct {
	Action, Reason string
	OccurredAt     int64
}

// EarningsMonth is Monitor's internal view. The partner DTO is built separately
// and does not carry the rule, the source version or the cost quality.
type EarningsMonth struct {
	AgencyID, Month, State, Method, Kind   string
	RateBPS, Version, Sequence, RecordedAt int64
	LatestSequence                         int64
	EstimateFen                            string
	RevenueMicro, CostMicro, ProfitMicro   *string // Totals; cost and profit stay nil while any cost is unknown.
	PendingCustomers, Customers            int
	Items                                  []EarningsItem
	Events                                 []EarningsEvent
}

func earningsMonth(month string) (time.Time, bool) {
	m, e := time.ParseInLocation("2006-01", month, time.FixedZone("CST", 8*3600))
	return m, e == nil && m.Format("2006-01") == month && m.Year() >= 2000
}
func earningsResource(agency, month string) string { return "earnings/" + agency + "/" + month }

// EarningsPermit derives the import identity from the registered source. In a
// real database an unregistered or revoked source, or a month outside its
// approved history, stops automatic adoption before any request is made.
func (a *ContractTerms) EarningsPermit(ctx context.Context, month string) (recon.Permit, error) {
	var out recon.Permit
	e := a.s.Read(ctx, func(tx *sql.Tx) error { var e error; out, e = a.earningsPermit(ctx, tx, month); return e })
	return out, e
}
func (a *ContractTerms) earningsPermit(ctx context.Context, q queryer, month string) (recon.Permit, error) {
	from, ok := earningsMonth(month)
	if !ok {
		return recon.Permit{}, ErrInvalid
	}
	out := recon.Permit{SiteID: a.site, SourceEpoch: a.epoch, Month: month, ProducerBuild: "recon-close-csv/1"}
	if _, e := activeRecovery(ctx, q); e != nil {
		return out, e
	}
	binding, e := a.businessSource(ctx, q)
	if e != nil {
		return out, e
	}
	if binding == "" { // Synthetic databases have no registered source.
		out.NamespaceProof, out.ManifestSHA256 = "synthetic", digest("synthetic automatic close")
		return out, nil
	}
	b, e := readSourceBinding(ctx, q, binding)
	if e != nil {
		return out, e
	}
	if from.Unix() < b.HistoryFrom || from.AddDate(0, 1, 0).Unix() > b.HistoryUntil {
		return out, ErrIdentity
	}
	out.NamespaceProof, out.ManifestSHA256 = b.NamespaceProof, binding
	return out, nil
}

// AdoptedClose returns the newest close used for this month, or 0.
func (a *ContractTerms) AdoptedClose(ctx context.Context, month string) (int64, error) {
	var seq int64
	e := a.s.Read(ctx, func(tx *sql.Tx) error { var e error; seq, _, e = a.adoptedClose(ctx, tx, month); return e })
	return seq, e
}
func (a *ContractTerms) adoptedClose(ctx context.Context, q queryer, month string) (int64, string, error) {
	var seq int64
	var batch string
	e := q.QueryRowContext(ctx, "SELECT sequence,batch_id FROM ref_earnings_close WHERE site_id=? AND source_epoch=? AND month=? ORDER BY sequence DESC LIMIT 1", a.site, a.epoch, month).Scan(&seq, &batch)
	if errors.Is(e, sql.ErrNoRows) {
		return 0, "", nil
	}
	return seq, batch, e
}

// AdoptImportedClose uses an already verified import of the same close instead
// of downloading it again. A different fingerprint for the same version is a
// conflict and never replaces the original.
func (a *ContractTerms) AdoptImportedClose(ctx context.Context, month string, seq int64, facts string) (bool, error) {
	if seq < 1 || !validDigest(facts) {
		return false, ErrInvalid
	}
	var batch, saved string
	e := a.s.Read(ctx, func(tx *sql.Tx) error {
		e := tx.QueryRowContext(ctx, "SELECT b.id,b.facts_digest FROM ref_source_batch b JOIN ref_source_acceptance x ON x.batch_id=b.id WHERE b.site_id=? AND b.source_epoch=? AND b.month=? AND b.basis='fixed-close' AND b.sequence=?", a.site, a.epoch, month, seq).Scan(&batch, &saved)
		if errors.Is(e, sql.ErrNoRows) {
			return nil
		}
		return e
	})
	if e != nil || batch == "" {
		return false, e
	}
	if saved != facts {
		return false, ErrConflict
	}
	return true, a.adopt(ctx, month, seq, batch)
}
func (a *ContractTerms) adoptionKey(month string, seq int64) (id, key string) {
	id = "close/" + month + "/" + strconv.FormatInt(seq, 10)
	return id, digest(a.site + "\x00" + a.epoch + "\x00" + id)
}
func (a *ContractTerms) adopt(ctx context.Context, month string, seq int64, batch string) error {
	check := func(c *sql.Conn) error { _, e := a.earningsPermit(ctx, c, month); return e }
	id, key := a.adoptionKey(month, seq)
	_, e := a.s.executeChecked(ctx, Command{earningsActor, earningsAdopt, key, digest(batch), "对账定稿自动采用"}, false, check, func(c *sql.Conn) (string, error) {
		_, e := c.ExecContext(ctx, "INSERT INTO ref_earnings_close VALUES(?,?,?,?,?,?)", a.site, a.epoch, month, seq, batch, a.s.now().Unix())
		return id, e
	})
	return e
}

// ImportClose stores one verified finalized original and adopts it. It can be
// repeated after a crash or a busy writer; nothing is counted twice.
func (a *ContractTerms) ImportClose(ctx context.Context, archive *recon.Archive, receipt recon.Receipt) error {
	p := receipt.Permit
	want, e := a.EarningsPermit(ctx, p.Month)
	if e != nil {
		return e
	}
	want.Sequence, want.FactsSHA256 = p.Sequence, p.FactsSHA256
	if archive == nil || p.Sequence < 1 || p != want {
		return ErrInvalid
	}
	lease, revision, done, e := a.claimClose(ctx, p, receipt.ID)
	if e != nil {
		return e
	}
	if !done {
		guard := func(ctx context.Context) (func(*sql.Conn) error, error) {
			return func(c *sql.Conn) error {
				now, e := a.earningsPermit(ctx, c, p.Month)
				now.Sequence, now.FactsSHA256 = p.Sequence, p.FactsSHA256
				if e == nil && now != p {
					e = ErrIdentity
				}
				return e
			}, nil
		}
		if _, e = a.s.importReconGuarded(ctx, archive, p, receipt.ID, lease, revision, guard); e != nil {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
			_ = a.s.FailTransient(cleanup, lease)
			cancel()
			return e
		}
	}
	return a.adopt(ctx, p.Month, p.Sequence, receipt.ID)
}

// claimClose reopens this one deterministic job after any earlier failure. The
// three-attempt limit of manual jobs would otherwise stop a month for good.
func (a *ContractTerms) claimClose(ctx context.Context, p recon.Permit, receipt string) (Lease, int64, bool, error) {
	in := ReconJobInput(p, receipt)
	out := Lease{Owner: earningsActor}
	var revision int64
	done := false
	e := a.s.write(ctx, func(c *sql.Conn) error {
		r, e := activeRecovery(ctx, c)
		if e != nil {
			return e
		}
		now := a.s.now().Unix()
		var state string
		var until int64
		e = c.QueryRowContext(ctx, "SELECT id,state,fence,lease_until FROM ref_job WHERE action=? AND scope=? AND input_digest=?", in.Action, in.Scope, in.InputDigest).Scan(&out.ID, &state, &out.Fence, &until)
		if errors.Is(e, sql.ErrNoRows) {
			if out.ID, e = newID(); e != nil {
				return e
			}
			_, e = c.ExecContext(ctx, "INSERT INTO ref_job(id,action,scope,input_digest,state,created_at) VALUES(?,?,?,?,'ready',?)", out.ID, in.Action, in.Scope, in.InputDigest, now)
		}
		if e != nil {
			return e
		}
		if state == "accepted" {
			done = true
			return nil
		}
		if (state == "running" || state == "staged") && until > now {
			return ErrBusy
		}
		if state == "quarantined" || state == "cancelled" {
			return ErrConflict
		}
		e = c.QueryRowContext(ctx, "SELECT revision FROM ref_source_head WHERE site_id=? AND source_epoch=? AND month=? AND basis='fixed-close'", a.site, a.epoch, p.Month).Scan(&revision)
		if e != nil && !errors.Is(e, sql.ErrNoRows) {
			return e
		}
		out.Fence, out.Until, out.RecoveryID = out.Fence+1, now+60, r.Incarnation
		_, e = c.ExecContext(ctx, "UPDATE ref_job SET state='running',owner=?,recovery_id=?,fence=?,lease_until=?,attempts=1,checkpoint='' WHERE id=?", out.Owner, r.Incarnation, out.Fence, out.Until, out.ID)
		return e
	})
	return out, revision, done, e
}

// EarningsPlan reads the current page configuration of one agency.
func (a *ContractTerms) EarningsPlan(ctx context.Context, agency string) (EarningsPlan, error) {
	var out EarningsPlan
	e := a.s.Read(ctx, func(tx *sql.Tx) error { var e error; out, e = a.earningsPlan(ctx, tx, agency); return e })
	return out, e
}
func (a *ContractTerms) earningsPlan(ctx context.Context, q rowsQueryer, agency string) (EarningsPlan, error) {
	out := EarningsPlan{AgencyID: agency}
	var enabled bool
	e := q.QueryRowContext(ctx, "SELECT CASE WHEN m.ruled=1 THEN m.method ELSE '' END,m.rate_bps,m.revision,a.enabled FROM ref_management_agency m JOIN ref_agency a ON a.id=m.agency_id WHERE m.agency_id=? AND m.site_id=? AND m.source_epoch=?", agency, a.site, a.epoch).Scan(&out.Method, &out.RateBPS, &out.Revision, &enabled)
	if errors.Is(e, sql.ErrNoRows) || e == nil && !enabled {
		return out, ErrEarningsUnready
	}
	if e != nil {
		return out, e
	}
	// The second half keeps customers attached through the earlier contract
	// screens until this page has its own record, exactly as the list shows them.
	// They count from the first month of their contract.
	now := a.now().Unix()
	rows, e := q.QueryContext(ctx, `SELECT g.directory_epoch,g.group_id,g.revision,ch.recorded_at FROM ref_management_group g JOIN ref_management_change ch ON ch.id=g.change_id
 WHERE g.site_id=? AND g.source_epoch=? AND g.agency_id=?
 UNION ALL SELECT o.directory_epoch,o.source_group_id,0,CAST(strftime('%s',i.from_at+28800,'unixepoch','+1 month') AS INTEGER)-28800 FROM ref_timeline_key k JOIN ref_timeline_head h ON h.scope_id=k.id JOIN ref_timeline_interval i ON i.revision_id=h.revision_id JOIN ref_org o ON o.id=k.org_id
 WHERE k.kind='assignment' AND k.site_id=? AND k.source_epoch=? AND i.agency_id=? AND i.from_at<=? AND i.until_at>?
 AND NOT EXISTS(SELECT 1 FROM ref_management_group g WHERE g.site_id=k.site_id AND g.source_epoch=k.source_epoch AND g.directory_epoch=o.directory_epoch AND g.group_id=o.source_group_id)
 ORDER BY 1,2 LIMIT 2001`, a.site, a.epoch, agency, a.site, a.epoch, agency, now, now)
	if e != nil {
		return out, e
	}
	defer rows.Close()
	for rows.Next() {
		var g EarningsGroup
		if e = rows.Scan(&g.DirectoryEpoch, &g.GroupID, &g.Revision, &g.RecordedAt); e != nil {
			return out, e
		}
		out.Groups = append(out.Groups, g)
	}
	if len(out.Groups) > 2000 {
		return out, ErrSourceLimit
	}
	return out, rows.Err()
}

// EarningsPending lists automatic work. An agency set up only after a close was
// adopted, or more than one month after the period, does not silently receive
// that old month; a manager can still generate it from the agency's details.
// The same holds for closes adopted while the agency was stopped.
func (a *ContractTerms) EarningsPending(ctx context.Context) ([]EarningsWork, error) {
	out := []EarningsWork{}
	e := a.s.Read(ctx, func(tx *sql.Tx) error {
		rows, e := tx.QueryContext(ctx, `SELECT h.agency_id,h.month FROM ref_earnings_head h JOIN ref_earnings_edition e ON e.id=h.edition_id
 WHERE h.site_id=? AND h.source_epoch=? AND e.sequence<(SELECT max(c.sequence) FROM ref_earnings_close c WHERE c.site_id=h.site_id AND c.source_epoch=h.source_epoch AND c.month=h.month) ORDER BY h.month,h.agency_id`, a.site, a.epoch)
		if e != nil {
			return e
		}
		for rows.Next() {
			var w EarningsWork
			if e = rows.Scan(&w.AgencyID, &w.Month); e != nil {
				break
			}
			out = append(out, w)
		}
		if e == nil {
			e = rows.Err()
		}
		_ = rows.Close()
		if e != nil {
			return e
		}
		todo := []EarningsWork{}
		rows, e = tx.QueryContext(ctx, `SELECT DISTINCT m.agency_id,c.month FROM ref_earnings_close c JOIN ref_management_agency m ON m.site_id=c.site_id AND m.source_epoch=c.source_epoch JOIN ref_agency a ON a.id=m.agency_id AND a.enabled=1
 WHERE c.site_id=? AND c.source_epoch=? AND NOT EXISTS(SELECT 1 FROM ref_earnings_head h WHERE h.site_id=c.site_id AND h.source_epoch=c.source_epoch AND h.month=c.month AND h.agency_id=m.agency_id)
 ORDER BY c.month,m.agency_id`, a.site, a.epoch)
		if e != nil {
			return e
		}
		for rows.Next() {
			w := EarningsWork{First: true}
			if e = rows.Scan(&w.AgencyID, &w.Month); e != nil {
				break
			}
			todo = append(todo, w)
		}
		if e == nil {
			e = rows.Err()
		}
		_ = rows.Close()
		if e != nil {
			return e
		}
		for _, w := range todo {
			if _, e = a.firstPlan(ctx, tx, w.AgencyID, w.Month); errors.Is(e, ErrEarningsUnready) {
				continue
			}
			if e != nil {
				return e
			}
			out = append(out, w)
		}
		return nil
	})
	return out, e
}

// adoption returns when the first close of a month was adopted: its position in
// the audit log and its time. Every change to a rule, a customer link or an
// agency's state is written with its own audit row, so that position orders
// them exactly, even within one second.
func (a *ContractTerms) adoption(ctx context.Context, q queryer, month string) (order, at int64, e error) {
	var seq int64
	e = q.QueryRowContext(ctx, "SELECT sequence,adopted_at FROM ref_earnings_close WHERE site_id=? AND source_epoch=? AND month=? ORDER BY sequence LIMIT 1", a.site, a.epoch, month).Scan(&seq, &at)
	if errors.Is(e, sql.ErrNoRows) {
		return 0, 0, ErrEarningsUnready
	}
	if e == nil {
		_, key := a.adoptionKey(month, seq)
		e = q.QueryRowContext(ctx, "SELECT audit_seq FROM ref_dedup WHERE actor=? AND action=? AND key=?", earningsActor, earningsAdopt, key).Scan(&order)
	}
	return order, at, e
}

// FirstEarningsPlan is what the automatic first result uses.
func (a *ContractTerms) FirstEarningsPlan(ctx context.Context, agency, month string) (EarningsPlan, error) {
	var out EarningsPlan
	e := a.s.Read(ctx, func(tx *sql.Tx) error { var e error; out, e = a.firstPlan(ctx, tx, agency, month); return e })
	return out, e
}

// firstPlan restores the rule and customers in force when the close was
// adopted, so later edits never reach a finalized month by themselves. It is
// ErrEarningsUnready when nothing may be generated automatically: the agency is
// stopped, was stopped at that moment, had no rule yet, or had no customer
// attached within one month after the period.
func (a *ContractTerms) firstPlan(ctx context.Context, q rowsQueryer, agency, month string) (EarningsPlan, error) {
	out := EarningsPlan{AgencyID: agency}
	start, ok := earningsMonth(month)
	if !ok {
		return out, ErrInvalid
	}
	order, adopted, e := a.adoption(ctx, q, month)
	if e != nil {
		return out, e
	}
	var allowed bool
	e = q.QueryRowContext(ctx, `SELECT a.enabled AND ?>COALESCE((SELECT max(x.seq) FROM ref_audit x WHERE x.resource=a.id AND x.action=?),0),
 (SELECT count(*) FROM ref_audit x WHERE x.resource=a.id AND x.action=? AND x.seq<?) FROM ref_agency a WHERE a.id=?`, order, agencyEnable, agencySave, order, agency).Scan(&allowed, &out.Revision)
	if errors.Is(e, sql.ErrNoRows) || e == nil && (!allowed || out.Revision == 0) {
		return out, ErrEarningsUnready
	}
	if e != nil {
		return out, e
	}
	// Each save raises the revision by one and keeps what it was based on.
	e = q.QueryRowContext(ctx, `SELECT json_extract(payload,'$.Method'),json_extract(payload,'$.RateBPS') FROM ref_management_change WHERE site_id=? AND source_epoch=? AND kind='agency' AND resource=? AND json_extract(payload,'$.ExpectedRevision')=?`, a.site, a.epoch, agency, out.Revision-1).Scan(&out.Method, &out.RateBPS)
	if errors.Is(e, sql.ErrNoRows) {
		return out, ErrEarningsUnready
	}
	if e != nil {
		return out, e
	}
	// The second half is the earlier contract screens, as in earningsPlan.
	rows, e := q.QueryContext(ctx, `WITH past AS (SELECT ch.resource,ch.payload,ch.recorded_at,max(x.seq) FROM ref_management_change ch JOIN ref_audit x ON x.resource=ch.id AND x.action=? WHERE ch.site_id=? AND ch.source_epoch=? AND ch.kind='association' AND x.seq<? GROUP BY ch.resource)
 SELECT json_extract(payload,'$.DirectoryEpoch'),json_extract(payload,'$.GroupID'),json_extract(payload,'$.ExpectedRevision')+1,recorded_at FROM past WHERE json_extract(payload,'$.AgencyID')=?
 UNION ALL SELECT o.directory_epoch,o.source_group_id,0,CAST(strftime('%s',i.from_at+28800,'unixepoch','+1 month') AS INTEGER)-28800 FROM ref_timeline_key k JOIN ref_timeline_head h ON h.scope_id=k.id JOIN ref_timeline_interval i ON i.revision_id=h.revision_id JOIN ref_org o ON o.id=k.org_id
 WHERE k.kind='assignment' AND k.site_id=? AND k.source_epoch=? AND i.agency_id=? AND i.from_at<=? AND i.until_at>?
 AND NOT EXISTS(SELECT 1 FROM past WHERE past.resource=o.directory_epoch||':'||o.source_group_id)
 ORDER BY 1,2 LIMIT 2001`, associationSave, a.site, a.epoch, order, agency, a.site, a.epoch, agency, adopted, adopted)
	if e != nil {
		return out, e
	}
	defer rows.Close()
	late := start.AddDate(0, 2, 0).Unix()
	for rows.Next() {
		var g EarningsGroup
		if e = rows.Scan(&g.DirectoryEpoch, &g.GroupID, &g.Revision, &g.RecordedAt); e != nil {
			return out, e
		}
		if g.RecordedAt < late && (g.Revision > 0 || g.RecordedAt <= adopted) {
			out.Groups = append(out.Groups, g)
		}
	}
	if e = rows.Err(); e != nil {
		return out, e
	}
	if len(out.Groups) > 2000 {
		return out, ErrSourceLimit
	}
	if len(out.Groups) == 0 {
		return out, ErrEarningsUnready
	}
	return out, nil
}

// GenerateEarnings creates the first result automatically. The write checks
// again that this month may still be generated and that the plan is unchanged,
// so work picked up before an agency was stopped is refused.
func (a *ContractTerms) GenerateEarnings(ctx context.Context, month string, plan EarningsPlan, customers []EarningsCustomer) error {
	raw, _ := json.Marshal([]any{month, plan, customers})
	id, e := newID()
	if e != nil {
		return e
	}
	_, e = a.s.executeChecked(ctx, Command{earningsActor, "earnings.generate", id, digest(string(raw)), "对账定稿后自动生成"}, false, func(c *sql.Conn) error { _, e := a.earningsPermit(ctx, c, month); return e }, func(c *sql.Conn) (string, error) {
		head, e := a.earningsHead(ctx, c, plan.AgencyID, month)
		if e != nil {
			return "", e
		}
		if head.edition != "" {
			return "", ErrConflict
		}
		due, e := a.firstPlan(ctx, c, plan.AgencyID, month)
		if e != nil {
			return "", e
		}
		return a.generate(ctx, c, month, "first", earningsActor, due, plan, customers, head)
	})
	return e
}

// RecalculateEarnings is the manager's explicit "重新计算本月": it adopts the
// current rate, association and customer names for this one month.
func (a *ContractTerms) RecalculateEarnings(ctx context.Context, token string, p ident.Proof, key, month string, expectedVersion int64, plan EarningsPlan, customers []EarningsCustomer) (Outcome, error) {
	if _, ok := earningsMonth(month); !ok || !validID(plan.AgencyID) || expectedVersion < 0 {
		return Outcome{}, ErrInvalid
	}
	// A retry with the same key must replay even if the directory moved on.
	in := struct {
		Agency, Month string
		Version       int64
	}{plan.AgencyID, month, expectedVersion}
	return a.s.executeChecked(ctx, adminCommand(p, "earnings.recalculate", key, "按当前比例和客户关联重新计算", in), false, func(c *sql.Conn) error {
		return a.earningsAccess(ctx, c, token, p, ident.Manage, plan.AgencyID)
	}, func(c *sql.Conn) (string, error) {
		head, e := a.earningsHead(ctx, c, plan.AgencyID, month)
		if e != nil {
			return "", e
		}
		if head.version != expectedVersion {
			return "", ErrConflict
		}
		if _, e = a.earningsPermit(ctx, c, month); e != nil {
			return "", e
		}
		current, e := a.earningsPlan(ctx, c, plan.AgencyID)
		if e != nil {
			return "", e
		}
		kind := "recalculated"
		if head.edition == "" {
			kind = "first"
		}
		return a.generate(ctx, c, month, kind, p.Principal(), current, plan, customers, head)
	})
}
func (a *ContractTerms) earningsAccess(ctx context.Context, q queryer, token string, p ident.Proof, need ident.Capability, agency string) error {
	if !validID(agency) {
		return ErrInvalid
	}
	row, e := a.managementStaff(ctx, q, token, p, need)
	if e != nil {
		return e
	}
	return a.managementAccess(ctx, q, row, agency)
}

// PauseEarnings hides or shows one agency month. Amounts and history stay.
func (a *ContractTerms) PauseEarnings(ctx context.Context, token string, p ident.Proof, key, agency, month string, paused bool) (Outcome, error) {
	if _, ok := earningsMonth(month); !ok {
		return Outcome{}, ErrInvalid
	}
	action, reason := "earnings.resume", "恢复在 Finance 显示"
	if paused {
		action, reason = "earnings.pause", "暂停在 Finance 显示"
	}
	return a.s.executeChecked(ctx, adminCommand(p, action, key, reason, []string{agency, month}), false, func(c *sql.Conn) error {
		return a.earningsAccess(ctx, c, token, p, ident.Manage, agency)
	}, func(c *sql.Conn) (string, error) {
		r, e := c.ExecContext(ctx, "UPDATE ref_earnings_head SET paused=? WHERE site_id=? AND source_epoch=? AND agency_id=? AND month=?", paused, a.site, a.epoch, agency, month)
		if e != nil {
			return "", e
		}
		if n, e := r.RowsAffected(); e != nil || n != 1 {
			return "", errors.Join(ErrNotFound, e)
		}
		return earningsResource(agency, month), nil
	})
}

type earningsHead struct {
	edition, method         string
	version, sequence, rate int64
	paused                  bool
}

func (a *ContractTerms) earningsHead(ctx context.Context, q queryer, agency, month string) (earningsHead, error) {
	var h earningsHead
	e := q.QueryRowContext(ctx, "SELECT e.id,e.version,e.sequence,CASE WHEN e.ruled=1 THEN e.method ELSE '' END,e.rate_bps,h.paused FROM ref_earnings_head h JOIN ref_earnings_edition e ON e.id=h.edition_id WHERE h.site_id=? AND h.source_epoch=? AND h.agency_id=? AND h.month=?", a.site, a.epoch, agency, month).Scan(&h.edition, &h.version, &h.sequence, &h.method, &h.rate, &h.paused)
	if errors.Is(e, sql.ErrNoRows) {
		e = nil
	}
	return h, e
}
func (a *ContractTerms) generate(ctx context.Context, c *sql.Conn, month, kind, actor string, current, plan EarningsPlan, customers []EarningsCustomer, head earningsHead) (string, error) {
	if !reflect.DeepEqual(current, plan) {
		return "", ErrConflict
	}
	linked := map[string]bool{}
	for _, g := range plan.Groups {
		linked[g.DirectoryEpoch+"\x00"+strconv.FormatInt(g.GroupID, 10)] = true
	}
	for _, customer := range customers {
		if !linked[customer.DirectoryEpoch+"\x00"+strconv.FormatInt(customer.GroupID, 10)] {
			return "", ErrInvalid
		}
	}
	return a.saveEarnings(ctx, c, plan.AgencyID, month, kind, actor, plan.Method, plan.RateBPS, customers, head)
}

// RefreshEarnings applies a newer close with the customers, names and rule that
// were frozen for this month. Only the source amounts can change.
func (a *ContractTerms) RefreshEarnings(ctx context.Context, agency, month string) error {
	id, e := newID()
	if e != nil {
		return e
	}
	_, e = a.s.executeChecked(ctx, Command{earningsActor, "earnings.refresh", id, digest(agency + month), "对账新版定稿自动更新"}, false, func(c *sql.Conn) error { _, e := a.earningsPermit(ctx, c, month); return e }, func(c *sql.Conn) (string, error) {
		head, e := a.earningsHead(ctx, c, agency, month)
		if e != nil {
			return "", e
		}
		if head.edition == "" {
			return "", ErrNotFound
		}
		seq, _, e := a.adoptedClose(ctx, c, month)
		if e != nil {
			return "", e
		}
		if seq <= head.sequence {
			return earningsResource(agency, month), nil
		}
		rows, e := c.QueryContext(ctx, "SELECT directory_epoch,group_id,name FROM ref_earnings_item WHERE edition_id=? ORDER BY position", head.edition)
		if e != nil {
			return "", e
		}
		customers := []EarningsCustomer{}
		for rows.Next() {
			var v EarningsCustomer
			if e = rows.Scan(&v.DirectoryEpoch, &v.GroupID, &v.Name); e != nil {
				break
			}
			customers = append(customers, v)
		}
		if e == nil {
			e = rows.Err()
		}
		_ = rows.Close()
		if e != nil {
			return "", e
		}
		return a.saveEarnings(ctx, c, agency, month, "new_close", earningsActor, head.method, head.rate, customers, head)
	})
	return e
}

type customerMoney struct {
	revenue, cost  int64
	unknown, quote bool
	plan           bool // Subscription revenue: its share is not agreed yet.
}

// closeMoney adds up the same rows as Recon's customer totals: wallet usage plus
// subscription revenue, under the customer recorded in the close itself. Usage
// cost includes usage paid by a plan, so leaving the plan revenue out would show
// a false loss. Company adjustment rows carry no customer and are already
// reflected in the usage cost.
func closeMoney(ctx context.Context, q rowsQueryer, batch string, groups []int64) (map[int64]customerMoney, error) {
	out := map[int64]customerMoney{}
	for part := range slices.Chunk(groups, 500) {
		args := []any{batch}
		for _, g := range part {
			args = append(args, strconv.FormatInt(g, 10))
		}
		rows, e := q.QueryContext(ctx, `SELECT customer_id,SUM(revenue_micro),SUM(cost_micro),MAX(kind='unknown'),MAX(kind='quote_estimate'),MAX(source='subscription') FROM ref_source_fact WHERE batch_id=? AND source IN ('usage','subscription') AND customer_id IN (`+strings.TrimSuffix(strings.Repeat("?,", len(part)), ",")+") GROUP BY customer_id", args...)
		if e != nil {
			return nil, e
		}
		for rows.Next() {
			var id int64
			var v customerMoney
			if e = rows.Scan(&id, &v.revenue, &v.cost, &v.unknown, &v.quote, &v.plan); e != nil {
				break
			}
			out[id] = v
		}
		if e == nil {
			e = rows.Err()
		}
		_ = rows.Close()
		if e != nil {
			return nil, e
		}
	}
	return out, nil
}

// earningsItem calculates one customer. Unknown cost leaves cost, profit and a
// profit-based share empty; it is never replaced by zero.
func earningsItem(method string, rate int64, v customerMoney) (EarningsItem, error) {
	out := EarningsItem{CostStatus: "allocated"}
	if v.quote {
		out.CostStatus = "estimated"
	}
	profit := new(big.Int).Sub(big.NewInt(v.revenue), big.NewInt(v.cost))
	if !profit.IsInt64() {
		return out, ErrInvalid
	}
	out.RevenueMicro = v.revenue
	base := out.RevenueMicro
	if v.unknown {
		out.CostStatus = "pending"
	} else {
		c, p := v.cost, profit.Int64()
		out.CostMicro, out.ProfitMicro = &c, &p
	}
	if method == "" {
		out.Unruled = true
		return out, nil
	}
	if v.plan {
		// Whether subscription revenue earns a commission has not been decided.
		// The amounts are facts; the share stays unconfirmed, never guessed.
		return out, nil
	}
	if method == "profit" {
		if v.unknown {
			return out, nil
		}
		base = *out.ProfitMicro
	} else if base < 0 {
		return out, nil // There is no agreed rule for sharing a net refund.
	}
	calc, e := margin.PreviewCommission(margin.CNY, margin.BeforeSharedCosts, rate, []margin.CustomerProfit{{CustomerID: "monthly", ProfitMicroUnits: base}})
	if e != nil {
		return out, ErrInvalid
	}
	out.Estimated = &calc.CommissionCents
	return out, nil
}
func (a *ContractTerms) saveEarnings(ctx context.Context, c *sql.Conn, agency, month, kind, actor, method string, rate int64, customers []EarningsCustomer, head earningsHead) (string, error) {
	seq, batch, e := a.adoptedClose(ctx, c, month)
	if e != nil {
		return "", e
	}
	if seq == 0 {
		return "", ErrEarningsUnready
	}
	if len(customers) > 2000 {
		return "", ErrSourceLimit
	}
	seen := map[int64]bool{}
	groups := []int64{}
	for _, customer := range customers {
		if customer.GroupID < 1 || seen[customer.GroupID] || !validText(customer.Name, 512) || !validText(customer.DirectoryEpoch, 80) {
			return "", ErrInvalid
		}
		seen[customer.GroupID] = true
		groups = append(groups, customer.GroupID)
	}
	for part := range slices.Chunk(groups, 500) {
		args := []any{a.site, a.epoch, month, agency}
		for _, g := range part {
			args = append(args, g)
		}
		var n int
		if e = c.QueryRowContext(ctx, `SELECT count(*) FROM ref_earnings_head h JOIN ref_earnings_item i ON i.edition_id=h.edition_id WHERE h.site_id=? AND h.source_epoch=? AND h.month=? AND h.agency_id<>? AND i.group_id IN (`+strings.TrimSuffix(strings.Repeat("?,", len(part)), ",")+")", args...).Scan(&n); e != nil {
			return "", e
		}
		if n != 0 {
			return "", ErrEarningsOverlap
		}
	}
	money, e := closeMoney(ctx, c, batch, groups)
	if e != nil {
		return "", e
	}
	edition, e := newID()
	if e != nil {
		return "", e
	}
	version := head.version + 1
	if _, e = c.ExecContext(ctx, "INSERT INTO ref_earnings_edition VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)", edition, a.site, a.epoch, agency, month, version, seq, kind, storedMethod(method), rate, len(customers), actor, a.s.now().Unix(), method != ""); e != nil {
		return "", e
	}
	for i, customer := range customers {
		item, e := earningsItem(method, rate, money[customer.GroupID]) // No rows: no consumption.
		if e != nil {
			return "", e
		}
		if item.ID, e = newID(); e != nil {
			return "", e
		}
		if _, e = c.ExecContext(ctx, "INSERT INTO ref_earnings_item VALUES(?,?,?,?,?,?,?,?,?,?,?)", item.ID, edition, i+1, customer.DirectoryEpoch, customer.GroupID, customer.Name, item.RevenueMicro, item.CostMicro, item.ProfitMicro, item.Estimated, item.CostStatus); e != nil {
			return "", e
		}
	}
	_, e = c.ExecContext(ctx, `INSERT INTO ref_earnings_head VALUES(?,?,?,?,?,?,0) ON CONFLICT(site_id,source_epoch,agency_id,month) DO UPDATE SET edition_id=excluded.edition_id,version=excluded.version`, a.site, a.epoch, agency, month, edition, version)
	return earningsResource(agency, month), e
}

func (a *ContractTerms) earningsItems(ctx context.Context, q rowsQueryer, edition string) ([]EarningsItem, error) {
	rows, e := q.QueryContext(ctx, "SELECT i.id,i.name,i.group_id,i.revenue_micro,i.cost_micro,i.profit_micro,i.estimate_fen,i.cost_status,e.ruled=0 FROM ref_earnings_item i JOIN ref_earnings_edition e ON e.id=i.edition_id WHERE i.edition_id=? ORDER BY i.position", edition)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	out := []EarningsItem{}
	for rows.Next() {
		var v EarningsItem
		if e = rows.Scan(&v.ID, &v.Name, &v.GroupID, &v.RevenueMicro, &v.CostMicro, &v.ProfitMicro, &v.Estimated, &v.CostStatus, &v.Unruled); e != nil {
			return nil, e
		}
		out = append(out, v)
	}
	return out, rows.Err()
}
func (a *ContractTerms) earningsView(ctx context.Context, q rowsQueryer, agency, month string) (EarningsMonth, error) {
	out := EarningsMonth{AgencyID: agency, Month: month, State: "not_generated", Items: []EarningsItem{}, Events: []EarningsEvent{}}
	var e error
	if out.LatestSequence, _, e = a.adoptedClose(ctx, q, month); e != nil {
		return out, e
	}
	if out.LatestSequence == 0 {
		out.State = "not_closed"
	}
	head, e := a.earningsHead(ctx, q, agency, month)
	if e != nil {
		return out, e
	}
	if head.edition == "" {
		if out.LatestSequence > 0 {
			return out, nil
		}
		plan, items, e := a.openEarnings(ctx, q, agency, month)
		if e != nil || len(items) == 0 {
			return out, e
		}
		out.State, out.Method, out.RateBPS, out.RecordedAt, out.Items = "provisional", plan.Method, plan.RateBPS, items[0].AsOf, items
		out.total()
		return out, nil
	}
	out.State = "shown"
	if head.paused {
		out.State = "paused"
	}
	out.Method, out.RateBPS, out.Version, out.Sequence = head.method, head.rate, head.version, head.sequence
	if e = q.QueryRowContext(ctx, "SELECT kind,recorded_at FROM ref_earnings_edition WHERE id=?", head.edition).Scan(&out.Kind, &out.RecordedAt); e != nil {
		return out, e
	}
	if out.Items, e = a.earningsItems(ctx, q, head.edition); e != nil {
		return out, e
	}
	open, e := a.hideOpenRule(ctx, q, agency, out.Items)
	if e != nil {
		return out, e
	}
	if open {
		out.Method, out.RateBPS = "", 0
	}
	out.total()
	return out, nil
}
func (m *EarningsMonth) total() {
	total, revenue, cost, known := new(big.Int), new(big.Int), new(big.Int), true
	for _, v := range m.Items {
		revenue.Add(revenue, big.NewInt(v.RevenueMicro))
		if v.CostMicro == nil {
			known = false
		} else {
			cost.Add(cost, big.NewInt(*v.CostMicro))
		}
		if v.Unruled {
			continue
		}
		if v.Estimated == nil {
			m.PendingCustomers++
		} else {
			total.Add(total, big.NewInt(*v.Estimated))
		}
	}
	m.Customers, m.EstimateFen = len(m.Items), total.String()
	r := revenue.String()
	m.RevenueMicro = &r
	if known {
		c, p := cost.String(), new(big.Int).Sub(revenue, cost).String()
		m.CostMicro, m.ProfitMicro = &c, &p
	}
}

// EarningsCounted names the agency whose generated result holds a customer.
type EarningsCounted map[string]string

func countedKey(directoryEpoch string, group int64) string {
	return directoryEpoch + "\x00" + strconv.FormatInt(group, 10)
}

// Elsewhere tells whether the month's customer is already part of another
// agency's generated result, so the list must not add its amounts again.
func (c EarningsCounted) Elsewhere(directoryEpoch string, group int64, agency string) bool {
	owner := c[countedKey(directoryEpoch, group)]
	return owner != "" && owner != agency
}
func (a *ContractTerms) earningsCounted(ctx context.Context, q rowsQueryer, month string) (EarningsCounted, error) {
	rows, e := q.QueryContext(ctx, "SELECT i.directory_epoch,i.group_id,h.agency_id FROM ref_earnings_head h JOIN ref_earnings_item i ON i.edition_id=h.edition_id WHERE h.site_id=? AND h.source_epoch=? AND h.month=?", a.site, a.epoch, month)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	out := EarningsCounted{}
	for rows.Next() {
		var epoch, agency string
		var group int64
		if e = rows.Scan(&epoch, &group, &agency); e != nil {
			return nil, e
		}
		out[countedKey(epoch, group)] = agency
	}
	return out, rows.Err()
}

// EarningsOverview returns one row per agency the manager may operate, and
// which customers the month's generated results already hold.
func (a *ContractTerms) EarningsOverview(ctx context.Context, token string, p ident.Proof, month string, agencies []string) (map[string]EarningsMonth, EarningsCounted, error) {
	if _, ok := earningsMonth(month); !ok {
		return nil, nil, ErrInvalid
	}
	out := map[string]EarningsMonth{}
	var counted EarningsCounted
	e := a.s.Read(ctx, func(tx *sql.Tx) error {
		for _, agency := range agencies {
			if e := a.earningsAccess(ctx, tx, token, p, ident.Read, agency); e != nil {
				return e
			}
			v, e := a.earningsView(ctx, tx, agency, month)
			if e != nil {
				return e
			}
			v.Items = nil
			out[agency] = v
		}
		var e error
		counted, e = a.earningsCounted(ctx, tx, month)
		return e
	})
	return out, counted, e
}

// MaxEarningsMonths bounds one listing of all months; older ones drop off.
const MaxEarningsMonths = 120

// earningsHistory lists every month from the first one with a close or a result
// up to the current one, newest first. A month without amounts stays in the
// list, so a period can name what it is missing.
func (a *ContractTerms) earningsHistory(ctx context.Context, q queryer) ([]string, error) {
	var first sql.NullString
	if e := q.QueryRowContext(ctx, "SELECT min(month) FROM (SELECT month FROM ref_earnings_close WHERE site_id=? AND source_epoch=? UNION ALL SELECT month FROM ref_earnings_head WHERE site_id=? AND source_epoch=?)", a.site, a.epoch, a.site, a.epoch).Scan(&first); e != nil {
		return nil, e
	}
	now := a.now().In(time.FixedZone("CST", 8*3600))
	current := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, now.Location())
	from := current.Format("2006-01")
	if first.Valid && first.String < from {
		from = first.String
	}
	if open := a.openMonths(); len(open) > 0 && open[0] < from {
		from = open[0]
	}
	out := []string{}
	for i := 0; i < MaxEarningsMonths; i++ {
		month := current.AddDate(0, -i, 0).Format("2006-01")
		if month < from {
			break
		}
		out = append(out, month)
	}
	return out, nil
}

// EarningsMonths returns every month of the given agencies from one snapshot,
// for quarter, year and running totals. Both lists are newest first.
func (a *ContractTerms) EarningsMonths(ctx context.Context, token string, p ident.Proof, agencies []string) (months []string, out map[string][]EarningsMonth, err error) {
	out = map[string][]EarningsMonth{}
	err = a.s.Read(ctx, func(tx *sql.Tx) error {
		if _, e := a.managementStaff(ctx, tx, token, p, ident.Read); e != nil {
			return e
		}
		var e error
		if months, e = a.earningsHistory(ctx, tx); e != nil {
			return e
		}
		for _, agency := range agencies {
			if e = a.earningsAccess(ctx, tx, token, p, ident.Read, agency); e != nil {
				return e
			}
			for _, month := range months {
				v, e := a.earningsView(ctx, tx, agency, month)
				if e != nil {
					return e
				}
				v.Items = nil
				out[agency] = append(out[agency], v)
			}
		}
		return nil
	})
	return
}

// EarningsDetail includes the frozen rule, amounts and operation history.
func (a *ContractTerms) EarningsDetail(ctx context.Context, token string, p ident.Proof, agency, month string) (EarningsMonth, error) {
	var out EarningsMonth
	if _, ok := earningsMonth(month); !ok {
		return out, ErrInvalid
	}
	e := a.s.Read(ctx, func(tx *sql.Tx) error {
		e := a.earningsAccess(ctx, tx, token, p, ident.Read, agency)
		if e != nil {
			return e
		}
		if out, e = a.earningsView(ctx, tx, agency, month); e != nil {
			return e
		}
		rows, e := tx.QueryContext(ctx, "SELECT action,reason,occurred_at FROM ref_audit WHERE resource=? ORDER BY occurred_at DESC,seq DESC LIMIT 50", earningsResource(agency, month))
		if e != nil {
			return e
		}
		defer rows.Close()
		for rows.Next() {
			var v EarningsEvent
			if e = rows.Scan(&v.Action, &v.Reason, &v.OccurredAt); e != nil {
				return e
			}
			out.Events = append(out.Events, v)
		}
		return rows.Err()
	})
	return out, e
}

// CloseIncome supplies the management list from the adopted close, or from the
// running calculation while the month is open (final is false). The caller
// passes only customers that this manager can already see.
func (a *ContractTerms) CloseIncome(ctx context.Context, token string, p ident.Proof, month string, groups []int64) (income map[int64]ManagementUserIncome, final bool, err error) {
	if _, ok := earningsMonth(month); !ok || len(groups) > 5000 {
		return nil, false, ErrInvalid
	}
	out := map[int64]ManagementUserIncome{}
	e := a.s.Read(ctx, func(tx *sql.Tx) error {
		if _, e := a.managementStaff(ctx, tx, token, p, ident.Read); e != nil {
			return e
		}
		seq, batch, e := a.adoptedClose(ctx, tx, month)
		if e != nil {
			return e
		}
		if seq == 0 {
			open := a.openMonth(month)
			if open == nil {
				return ErrNotFound
			}
			for _, id := range groups {
				if v, ok := open.customers[id]; ok {
					out[id] = ManagementUserIncome{Revenue: v.revenue, Cost: v.cost, Unknown: v.unknown}
				}
			}
			return nil
		}
		final = true
		money, e := closeMoney(ctx, tx, batch, groups)
		for id, v := range money {
			out[id] = ManagementUserIncome{Revenue: v.revenue, Cost: v.cost, Unknown: v.unknown}
		}
		return e
	})
	return out, final, e
}

// PartnerMonths lists months the signed-in partner can open, newest first.
func (a *ContractTerms) PartnerMonths(ctx context.Context, token string, p ident.Proof) (visible []string, managed map[string]bool, err error) {
	managed = map[string]bool{}
	err = a.s.Read(ctx, func(tx *sql.Tx) error {
		row, e := publicationAgent(ctx, tx, token, p, a.now())
		if e != nil {
			return e
		}
		rows, e := tx.QueryContext(ctx, "SELECT h.month,h.paused=0 AND e.customers>0 FROM ref_earnings_head h JOIN ref_earnings_edition e ON e.id=h.edition_id WHERE h.site_id=? AND h.source_epoch=? AND h.agency_id=? ORDER BY h.month DESC", a.site, a.epoch, row.AgencyID)
		if e != nil {
			return e
		}
		defer rows.Close()
		for rows.Next() {
			var month string
			var show bool
			if e = rows.Scan(&month, &show); e != nil {
				return e
			}
			managed[month] = true
			if show {
				visible = append(visible, month)
			}
		}
		e = rows.Err()
		_ = rows.Close()
		if e != nil {
			return e
		}
		for _, month := range a.openMonths() {
			if managed[month] {
				continue
			}
			items, e := a.partnerOpenEarnings(ctx, tx, row.AgencyID, month)
			if e != nil {
				return e
			}
			if len(items) > 0 {
				managed[month] = true
				visible = append(visible, month)
			}
		}
		return nil
	})
	return
}

// hideOpenRule removes the share of a finished month from Finance and Monitor
// while the agency has no commission rule, and reports whether that is so. The
// stored result stays as it is and shows again once a rule is set. The changed
// ID keeps one paged view from mixing both forms.
func (a *ContractTerms) hideOpenRule(ctx context.Context, q rowsQueryer, agency string, items []EarningsItem) (bool, error) {
	var open bool
	if e := q.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM ref_management_agency WHERE agency_id=? AND site_id=? AND source_epoch=? AND ruled=0)", agency, a.site, a.epoch).Scan(&open); e != nil || !open {
		return false, e
	}
	for i := range items {
		if !items[i].Unruled {
			items[i].ID = digest(items[i].ID + "\x00open-rule")[:32]
			items[i].Unruled, items[i].Estimated = true, nil
		}
	}
	return true, nil
}

// PartnerEarnings reads the frozen result of the signed-in partner, or the
// running amounts of a month that is not finalized yet. managed is
// true once automatic earnings own the month, including while it is paused, so
// an older manual publication can never reappear behind it.
func (a *ContractTerms) PartnerEarnings(ctx context.Context, token string, p ident.Proof, month string, refs []string) (items []EarningsItem, managed bool, err error) {
	if _, ok := earningsMonth(month); !ok {
		return nil, false, ErrInvalid
	}
	err = a.s.Read(ctx, func(tx *sql.Tx) error {
		row, e := publicationAgent(ctx, tx, token, p, a.now())
		if e != nil {
			return e
		}
		head, e := a.earningsHead(ctx, tx, row.AgencyID, month)
		if e != nil {
			return e
		}
		managed, items = true, []EarningsItem{}
		if head.edition == "" {
			if items, e = a.partnerOpenEarnings(ctx, tx, row.AgencyID, month); e != nil {
				return e
			}
			if managed = len(items) > 0; !managed {
				return nil
			}
		} else if !head.paused {
			if items, e = a.earningsItems(ctx, tx, head.edition); e != nil {
				return e
			}
			if _, e = a.hideOpenRule(ctx, tx, row.AgencyID, items); e != nil {
				return e
			}
		}
		if refs != nil && !slices.EqualFunc(items, refs, func(v EarningsItem, ref string) bool { return v.ID == ref }) {
			return ErrNotFound
		}
		return nil
	})
	return
}
