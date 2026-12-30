//go:build unix

package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/daily"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source/recon"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/terms"
)

// DailyOrganizationRequest selects an INTERNAL projection, not permission to
// publish costs. The cost basis is explicit and never picked by a portal user.
type DailyOrganizationRequest struct{ Key, Reason, AgencyID, OrganizationID, CostBasis string }

func (r DailyOrganizationRequest) valid() bool {
	return validText(r.Key, 96) && validText(r.Reason, 500) && validID(r.AgencyID) && validID(r.OrganizationID) && (r.CostBasis == "before_company_adjustments" || r.CostBasis == "after_company_adjustments")
}

// DailyOrganizationView is internal immutable evidence. Source account IDs,
// dependencies and internal scope never belong in the eventual public DTO.
type DailyOrganizationView struct {
	ID, AgencyID, OrganizationID, Name, Month, BatchID string
	CostBasis, Status, Reason, Algorithm, Dependency   string
	ComputedAt, SourceUntil                            int64
	PeriodFrom, PeriodUntil                            int64
	SourceUsers                                        []int64
	Rows                                               []daily.OrganizationDay
}

// DailyOrganizationJobInput binds one actor, command, source and finite source
// approval window. A resumed worker cannot silently extend its deadline.
func DailyOrganizationJobInput(actor string, in DailyOrganizationRequest, batch string, until int64) JobInput {
	raw, _ := json.Marshal(struct {
		Actor   string
		Request DailyOrganizationRequest
		Batch   string
		Until   int64
	}{actor, in, batch, until})
	return JobInput{"daily.calculate", digest(in.AgencyID + "\x00" + in.OrganizationID), digest(string(raw))}
}

// EnqueueDailyOrganization only admits accepted daily sources and live staff.
func (a *ContractTerms) EnqueueDailyOrganization(ctx context.Context, token string, p ident.Proof, in DailyOrganizationRequest, batch string, until int64) (Outcome, error) {
	if a.s.id.Environment != "synthetic" || !in.valid() || !validDigest(batch) || until <= time.Now().Unix() {
		return Outcome{}, ErrInvalid
	}
	job := DailyOrganizationJobInput(p.Principal(), in, batch, until)
	return a.s.executeChecked(ctx, adminCommand(p, "daily-org.enqueue", in.Key, in.Reason, job), false,
		func(c *sql.Conn) error {
			row, err := a.check(ctx, c, token, p, ident.Prepare, in.AgencyID, true)
			if err != nil {
				return err
			}
			return a.organizationContext(ctx, c, row, in.OrganizationID, in.AgencyID)
		}, func(c *sql.Conn) (string, error) {
			var n int
			if err := c.QueryRowContext(ctx, "SELECT count(*) FROM ref_day_batch b JOIN ref_day_acceptance x ON x.batch_id=b.id WHERE b.id=? AND b.site_id=? AND b.source_epoch=?", batch, a.site, a.epoch).Scan(&n); err != nil {
				return "", err
			}
			if n != 1 {
				return "", ErrNotFound
			}
			var id string
			err := c.QueryRowContext(ctx, "SELECT id FROM ref_job WHERE action=? AND scope=? AND input_digest=?", job.Action, job.Scope, job.InputDigest).Scan(&id)
			if err == nil {
				return id, nil
			}
			if !errors.Is(err, sql.ErrNoRows) {
				return "", err
			}
			if err = c.QueryRowContext(ctx, "SELECT count(*) FROM ref_job WHERE state IN ('ready','running','staged','retry_wait')").Scan(&n); err != nil {
				return "", err
			}
			if n >= 32 {
				return "", ErrBusy
			}
			id, err = newID()
			if err != nil {
				return "", err
			}
			_, err = c.ExecContext(ctx, "INSERT INTO ref_job(id,action,scope,input_digest,state,checkpoint,created_at) VALUES(?,?,?,?,'ready',?,?)", id, job.Action, job.Scope, job.InputDigest, "daily-org:"+batch, a.s.now().Unix())
			return id, err
		})
}

func dailyUsers(b recon.DailyBatch) ([]int64, error) {
	users := map[int64]bool{}
	for _, u := range b.Monthly.Users {
		users[u.ID] = true
	}
	for _, row := range b.Rows {
		users[row.Identity.UserID] = true
	}
	if len(users) > 500 {
		return nil, ErrSourceLimit
	}
	out := make([]int64, 0, len(users))
	for id := range users {
		if id <= 0 {
			return nil, ErrSchema
		}
		out = append(out, id)
	}
	slices.Sort(out)
	return out, nil
}

// Daily projections depend on all source identities, not commission rules.
// The same bounded publication guard is checked again on every portal read.
func (a *ContractTerms) dailyDependencies(ctx context.Context, q publicationQuery, agency, org, batch string, users []int64, from, to int64) (string, error) {
	b, err := a.publicationBasis(ctx, q, agency, []string{org}, users, from, to)
	if err != nil {
		return "", err
	}
	return b.hash(publicationPlan{Batch: batch, Site: a.site, Epoch: a.epoch, Org: org, Users: users, SelectedUsers: users}), nil
}

func (a *ContractTerms) dailyHistories(ctx context.Context, tx *sql.Tx, org, agency string, b recon.DailyBatch, users []int64) (daily.Histories, string, bool, error) {
	h := daily.Histories{Scope: daily.Scope{SiteID: a.site, SourceEpoch: a.epoch, Month: b.Monthly.Month}}
	var name, version string
	var deleted bool
	err := tx.QueryRowContext(ctx, "SELECT v.id,v.name,v.deleted FROM ref_org_head h JOIN ref_org_version v ON v.id=h.version_id WHERE h.site_id=? AND h.source_epoch=? AND h.org_id=?", a.site, a.epoch, org).Scan(&version, &name, &deleted)
	if errors.Is(err, sql.ErrNoRows) {
		return h, "", false, ErrNotFound
	}
	if err != nil {
		return h, "", false, err
	}
	if deleted {
		return h, name, false, ErrConflict
	}
	h.Organizations = []daily.Organization{{ID: org, Name: name}}
	expected, err := directoryMembers(ctx, tx, version)
	if err != nil {
		return h, name, false, err
	}
	all := slices.Clone(users)
	for id := range expected {
		all = append(all, id)
	}
	slices.Sort(all)
	all = slices.Compact(all)
	if len(all) > 500 {
		return h, name, false, ErrSourceLimit
	}
	members, memberRevisions, err := a.dailyMemberships(ctx, tx, all)
	if err != nil {
		return h, name, false, err
	}
	revisions := map[string]bool{}
	for id, intervals := range members {
		normalized, err := terms.Normalize(terms.Membership, intervals)
		if err != nil {
			return h, name, false, ErrSchema
		}
		members[id] = normalized
		selected := []terms.Interval{}
		for _, in := range normalized {
			if in.OrganizationID == org {
				selected = append(selected, in)
			}
		}
		if len(selected) > 0 {
			h.Memberships = append(h.Memberships, daily.Membership{UserID: id, Intervals: selected})
			revisions[memberRevisions[id]] = true
		}
	}
	assignment, err := a.dailyAssignment(ctx, tx, org, revisions)
	if err != nil {
		return h, name, false, err
	}
	h.Responsibilities = []daily.Responsibility{{OrganizationID: org, Intervals: assignment}}
	ready := true
	if len(revisions) > 0 {
		params := []any{}
		for revision := range revisions {
			params = append(params, revision)
		}
		marks := strings.TrimSuffix(strings.Repeat("?,", len(params)), ",")
		var stale int
		if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM ref_timeline_org_ref r LEFT JOIN ref_org_head h
 ON h.org_id=r.org_id AND h.site_id=r.site_id AND h.source_epoch=r.source_epoch
 WHERE r.revision_id IN (`+marks+`) AND (h.version_id IS NULL OR h.version_id<>r.version_id)`, params...).Scan(&stale); err != nil {
			return h, name, false, err
		}
		ready = stale == 0
	}
	for _, r := range b.Rows {
		in, ok := terms.At(members[r.Identity.UserID], r.From)
		relevant := expected[r.Identity.UserID]
		for _, old := range members[r.Identity.UserID] {
			if old.OrganizationID == org && old.From < b.Monthly.To && old.Until > b.Monthly.From {
				relevant = true
			}
		}
		if !ok || in.Until < r.To {
			if relevant {
				ready = false
			}
			continue
		}
		if in.OrganizationID != org {
			continue
		}
		responsible, ok := terms.At(assignment, r.From)
		if !ok || responsible.Until < r.To {
			ready = false
		}
	}
	return h, name, ready, nil
}

// dailyMemberships reads approved membership intervals and the revision of each user.
func (a *ContractTerms) dailyMemberships(ctx context.Context, tx *sql.Tx, all []int64) (map[int64][]terms.Interval, map[int64]string, error) {
	members := map[int64][]terms.Interval{}
	memberRevisions := map[int64]string{}
	if len(all) > 0 {
		params := []any{a.site, a.epoch}
		for _, id := range all {
			params = append(params, id)
		}
		marks := strings.TrimSuffix(strings.Repeat("?,", len(all)), ",")
		rows, err := tx.QueryContext(ctx, `SELECT k.user_id,r.id,i.from_at,i.until_at,i.org_id,COALESCE(ap.state,'')
 FROM ref_timeline_key k JOIN ref_timeline_head h ON h.scope_id=k.id
 JOIN ref_timeline_rev r ON r.id=h.revision_id AND r.sealed=1
 JOIN ref_timeline_interval i ON i.revision_id=r.id
 LEFT JOIN ref_timeline_approval ap ON ap.revision_id=r.id
 WHERE k.site_id=? AND k.source_epoch=? AND k.kind='membership' AND k.user_id IN (`+marks+`) ORDER BY k.user_id,i.from_at LIMIT 50001`, params...)
		if err != nil {
			return nil, nil, err
		}
		n := 0
		for rows.Next() {
			n++
			var id int64
			var state, revision string
			var in terms.Interval
			if err = rows.Scan(&id, &revision, &in.From, &in.Until, &in.OrganizationID, &state); err != nil {
				break
			}
			if state != "used" {
				err = ErrConflict
				break
			}
			members[id] = append(members[id], in)
			memberRevisions[id] = revision
		}
		if err == nil {
			err = rows.Err()
		}
		_ = rows.Close()
		if err != nil {
			return nil, nil, err
		}
		if n > 50000 {
			return nil, nil, ErrSourceLimit
		}
	}
	return members, memberRevisions, nil
}

// dailyAssignment reads approved responsibility and records its revisions.
func (a *ContractTerms) dailyAssignment(ctx context.Context, tx *sql.Tx, org string, revisions map[string]bool) ([]terms.Interval, error) {
	assignment := []terms.Interval{}
	rows, err := tx.QueryContext(ctx, `SELECT r.id,i.from_at,i.until_at,COALESCE(i.agency_id,''),i.agreement_ref,COALESCE(ap.state,'')
 FROM ref_timeline_key k JOIN ref_timeline_head h ON h.scope_id=k.id
 JOIN ref_timeline_rev r ON r.id=h.revision_id AND r.sealed=1
 JOIN ref_timeline_interval i ON i.revision_id=r.id
 LEFT JOIN ref_timeline_approval ap ON ap.revision_id=r.id
 WHERE k.site_id=? AND k.source_epoch=? AND k.kind='assignment' AND k.org_id=? ORDER BY i.from_at LIMIT 101`, a.site, a.epoch, org)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var in terms.Interval
		var state, revision string
		if err = rows.Scan(&revision, &in.From, &in.Until, &in.AgencyID, &in.AgreementRef, &state); err != nil {
			break
		}
		if state != "used" {
			err = ErrConflict
			break
		}
		assignment = append(assignment, in)
		revisions[revision] = true
	}
	if err == nil {
		err = rows.Err()
	}
	_ = rows.Close()
	if err != nil {
		return nil, err
	}
	assignment, err = terms.Normalize(terms.Assignment, assignment)
	if err != nil {
		return nil, ErrSchema
	}
	return assignment, nil
}

// CalculateDailyOrganizationSynthetic precomputes a bounded organization view
// as an explicit worker command. No GET, UI or portal request performs this work.
func (a *ContractTerms) CalculateDailyOrganizationSynthetic(ctx context.Context, token string, p ident.Proof, in DailyOrganizationRequest, batchID string, l Lease, until int64, reauthorize func(context.Context) (ident.Proof, error)) (Outcome, error) {
	if a.s.id.Environment != "synthetic" || !in.valid() || !validDigest(batchID) || until <= time.Now().Unix() || reauthorize == nil {
		return Outcome{}, ErrInvalid
	}
	if err := a.s.Read(ctx, func(tx *sql.Tx) error {
		row, err := a.check(ctx, tx, token, p, ident.Prepare, in.AgencyID, true)
		if err != nil {
			return err
		}
		return a.organizationContext(ctx, tx, row, in.OrganizationID, in.AgencyID)
	}); err != nil {
		return Outcome{}, err
	}
	b, err := a.s.DailySnapshot(ctx, batchID)
	if err != nil {
		return Outcome{}, err
	}
	if b.Monthly.SiteID != a.site || b.Monthly.SourceEpoch != a.epoch {
		return Outcome{}, ErrNotFound
	}
	users, err := dailyUsers(b)
	if err != nil {
		return Outcome{}, err
	}
	view := DailyOrganizationView{AgencyID: in.AgencyID, OrganizationID: in.OrganizationID, BatchID: batchID, Month: b.Monthly.Month, CostBasis: in.CostBasis,
		Algorithm: "organization-daily-projection/1", Status: "ready", ComputedAt: b.Monthly.ComputedAt, SourceUntil: until, PeriodFrom: b.Monthly.From, PeriodUntil: b.Monthly.To, SourceUsers: users, Rows: []daily.OrganizationDay{}}
	var h daily.Histories
	var historyReady bool
	err = a.s.Read(ctx, func(tx *sql.Tx) error {
		row, err := a.check(ctx, tx, token, p, ident.Prepare, in.AgencyID, true)
		if err != nil {
			return err
		}
		if err = a.organizationContext(ctx, tx, row, in.OrganizationID, in.AgencyID); err != nil {
			return err
		}
		h, view.Name, historyReady, err = a.dailyHistories(ctx, tx, in.OrganizationID, in.AgencyID, b, users)
		if err != nil {
			return err
		}
		view.Dependency, err = a.dailyDependencies(ctx, tx, in.AgencyID, in.OrganizationID, batchID, users, b.Monthly.From, b.Monthly.To)
		return err
	})
	if err != nil {
		return Outcome{}, err
	}
	result, err := daily.AggregateRecon(ctx, b, h, in.CostBasis)
	if err != nil {
		return Outcome{}, err
	}
	if !historyReady {
		view.Status, view.Reason = "pending", "organization_history_unavailable"
	} else {
		for _, row := range result.Rows {
			if row.OrganizationID == in.OrganizationID && row.AgencyID == in.AgencyID {
				view.Rows = append(view.Rows, row)
			}
		}
		if len(view.Rows) == 0 {
			view.Status, view.Reason = "pending", "no_daily_facts"
		}
	}
	raw, err := json.Marshal(view)
	if err != nil || len(raw) > 256<<10 {
		return Outcome{}, ErrSourceLimit
	}
	input := digest(string(raw))
	fresh, err := reauthorize(ctx)
	if err != nil {
		return Outcome{}, err
	}
	if fresh.Principal() != p.Principal() || fresh.Person() != p.Person() || time.Now().Unix() >= until {
		return Outcome{}, ident.ErrForbidden
	}
	expected := DailyOrganizationJobInput(p.Principal(), in, batchID, until)
	cmd := Command{l.Owner, "daily-org.complete", l.ID, input, "synthetic organization day projection"}
	return a.s.executeChecked(ctx, cmd, false, func(c *sql.Conn) error {
		row, err := a.check(ctx, c, token, fresh, ident.Prepare, in.AgencyID, true)
		if err != nil {
			return err
		}
		if err = a.organizationContext(ctx, c, row, in.OrganizationID, in.AgencyID); err != nil {
			return err
		}
		if time.Now().Unix() >= until {
			return ErrConflict
		}
		return a.s.trialLease(ctx, c, l, expected)
	}, func(c *sql.Conn) (string, error) {
		dependency, err := a.dailyDependencies(ctx, c, in.AgencyID, in.OrganizationID, batchID, users, b.Monthly.From, b.Monthly.To)
		if err != nil {
			return "", err
		}
		if dependency != view.Dependency {
			return "", ErrConflict
		}
		var id string
		err = c.QueryRowContext(ctx, "SELECT id FROM ref_day_org_snapshot WHERE site_id=? AND source_epoch=? AND agency_id=? AND org_id=? AND batch_id=? AND input_digest=?", a.site, a.epoch, in.AgencyID, in.OrganizationID, batchID, input).Scan(&id)
		if errors.Is(err, sql.ErrNoRows) {
			id, err = newID()
			if err != nil {
				return "", err
			}
			_, err = c.ExecContext(ctx, "INSERT INTO ref_day_org_snapshot VALUES(?,?,?,?,?,?,?,?,?,?,?)", id, a.site, a.epoch, in.AgencyID, in.OrganizationID, batchID, input, string(raw), input, p.Principal(), a.s.now().Unix())
		}
		if err != nil {
			return "", err
		}
		_, err = c.ExecContext(ctx, "UPDATE ref_job SET state='accepted',result_ref=?,completed_at=?,owner='',lease_until=0 WHERE id=?", id, a.s.now().Unix(), l.ID)
		return id, err
	})
}

// ReadDailyOrganization does not rebuild data. History changes invalidate the
// old view and clear its amounts; a new calculation is an explicit command.
func (a *ContractTerms) ReadDailyOrganization(ctx context.Context, token string, p ident.Proof, id, agency, org string) (DailyOrganizationView, error) {
	if !validID(id) || !validID(agency) || !validID(org) {
		return DailyOrganizationView{}, ErrInvalid
	}
	var out DailyOrganizationView
	err := a.s.Read(ctx, func(tx *sql.Tx) error {
		row, err := a.check(ctx, tx, token, p, ident.Read, agency, false)
		if err != nil {
			return err
		}
		if err = a.organizationContext(ctx, tx, row, org, agency); err != nil {
			return err
		}
		var raw, hash string
		err = tx.QueryRowContext(ctx, "SELECT payload,payload_digest FROM ref_day_org_snapshot WHERE id=? AND site_id=? AND source_epoch=? AND agency_id=? AND org_id=?", id, a.site, a.epoch, agency, org).Scan(&raw, &hash)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		if digest(raw) != hash || json.Unmarshal([]byte(raw), &out) != nil || out.OrganizationID != org || out.AgencyID != agency {
			return ErrSchema
		}
		dependency, err := a.dailyDependencies(ctx, tx, agency, org, out.BatchID, out.SourceUsers, out.PeriodFrom, out.PeriodUntil)
		if err != nil {
			return err
		}
		if dependency != out.Dependency || time.Now().Unix() >= out.SourceUntil {
			out.Status, out.Reason, out.Rows = "stale", "source_or_history_changed", []daily.OrganizationDay{}
		}
		out.ID = id
		return nil
	})
	if err != nil {
		return DailyOrganizationView{}, err
	}
	return out, nil
}

// DailyOrganizationJob is scoped progress, not a generic job lookup or a new
// calculation. It uses the existing job-status DTO only inside Monitor.
func (a *ContractTerms) DailyOrganizationJob(ctx context.Context, token string, p ident.Proof, agency, org, batch, id string) (TrialJobState, error) {
	if !validID(id) || !validID(org) || !validDigest(batch) {
		return TrialJobState{}, ErrInvalid
	}
	var out TrialJobState
	err := a.s.Read(ctx, func(tx *sql.Tx) error {
		row, e := a.check(ctx, tx, token, p, ident.Read, agency, false)
		if e != nil {
			return e
		}
		if e = a.organizationContext(ctx, tx, row, org, agency); e != nil {
			return e
		}
		var action, scope, checkpoint string
		e = tx.QueryRowContext(ctx, "SELECT id,state,result_ref,attempts,action,scope,checkpoint FROM ref_job WHERE id=?", id).Scan(&out.ID, &out.State, &out.Result, &out.Attempts, &action, &scope, &checkpoint)
		if errors.Is(e, sql.ErrNoRows) {
			return ErrNotFound
		}
		if e != nil {
			return e
		}
		if action != "daily.calculate" || scope != digest(agency+"\x00"+org) || checkpoint != "daily-org:"+batch {
			return ErrNotFound
		}
		return nil
	})
	if err != nil {
		return TrialJobState{}, err
	}
	return out, nil
}
