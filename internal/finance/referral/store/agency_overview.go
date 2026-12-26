package store

import (
	"context"
	"database/sql"
	"time"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
)

type AgencyOrganization struct {
	ID, Name             string
	GroupID, From, Until int64
	Deleted              bool
}

type AgencyRecipient struct {
	ID, Login          string
	Enabled, Activated bool
}

type AgencyOverview struct {
	Organizations []AgencyOrganization
	Recipients    []AgencyRecipient
}

// AgencyOverview enumerates actual, activated responsibility intervals, not
// observed directory contexts or unapproved drafts. The month is half open in
// Asia/Shanghai. Recipient choices are read-only metadata, never account powers.
func (a *ContractTerms) AgencyOverview(ctx context.Context, token string, p ident.Proof, agency, month string) (AgencyOverview, error) {
	out := AgencyOverview{Organizations: []AgencyOrganization{}, Recipients: []AgencyRecipient{}}
	if !validID(agency) || !(EngineScope{SiteID: a.site, SourceEpoch: a.epoch, OriginalMonth: month}).valid() {
		return out, ErrInvalid
	}
	l, e := time.LoadLocation("Asia/Shanghai")
	if e != nil {
		return out, e
	}
	from, e := time.ParseInLocation("2006-01", month, l)
	if e != nil {
		return out, ErrInvalid
	}
	until := from.AddDate(0, 1, 0)
	e = a.s.Read(ctx, func(tx *sql.Tx) error {
		if _, e := a.check(ctx, tx, token, p, ident.Read, agency, false); e != nil {
			return e
		}
		rows, e := tx.QueryContext(ctx, `SELECT k.org_id,COALESCE(NULLIF(v.name,''),o.name),o.source_group_id,i.from_at,i.until_at,v.deleted
 FROM ref_timeline_key k JOIN ref_timeline_head h ON h.scope_id=k.id
 JOIN ref_timeline_rev r ON r.id=h.revision_id AND r.sealed=1
 JOIN ref_timeline_approval ap ON ap.revision_id=r.id AND ap.state='used'
 JOIN ref_timeline_interval i ON i.revision_id=r.id
 JOIN ref_org o ON o.id=k.org_id
 JOIN ref_org_head oh ON oh.org_id=k.org_id AND oh.site_id=k.site_id AND oh.source_epoch=k.source_epoch
 JOIN ref_org_version v ON v.id=oh.version_id AND v.sealed=1
 WHERE k.kind='assignment' AND k.site_id=? AND k.source_epoch=? AND i.agency_id=? AND i.from_at<? AND i.until_at>?
 ORDER BY k.org_id,i.from_at LIMIT 501`, a.site, a.epoch, agency, until.Unix(), from.Unix())
		if e != nil {
			return e
		}
		for rows.Next() {
			var v AgencyOrganization
			if e = rows.Scan(&v.ID, &v.Name, &v.GroupID, &v.From, &v.Until, &v.Deleted); e != nil {
				break
			}
			out.Organizations = append(out.Organizations, v)
		}
		if e == nil {
			e = rows.Err()
		}
		_ = rows.Close()
		if e != nil {
			return e
		}
		if len(out.Organizations) > 500 {
			return ErrSourceLimit
		}
		rows, e = tx.QueryContext(ctx, `SELECT id,login_norm,enabled,(password_record<>'' OR EXISTS(SELECT 1 FROM ref_principal_original o WHERE o.principal_id=ref_principal.id)) FROM ref_principal WHERE agency_id=? ORDER BY id LIMIT 101`, agency)
		if e != nil {
			return e
		}
		defer rows.Close()
		for rows.Next() {
			var v AgencyRecipient
			if e = rows.Scan(&v.ID, &v.Login, &v.Enabled, &v.Activated); e != nil {
				return e
			}
			out.Recipients = append(out.Recipients, v)
		}
		if len(out.Recipients) > 100 {
			return ErrSourceLimit
		}
		return rows.Err()
	})
	if e != nil {
		return AgencyOverview{}, e
	}
	return out, nil
}
