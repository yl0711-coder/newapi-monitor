package pgstore

import (
	"context"
	"database/sql"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"time"
)

type AuthGrant struct {
	Scope                            siteusage.Scope
	Active, UsageRead, DirectoryRead bool
	TTL                              time.Duration
	ApprovalRef                      string
}

// SetGrant changes only an explicitly registered HK origin. expected zero is
// create-only; other versions are CAS. This is controlled configuration, not a
// public API and not consent to provision a production principal.
func (a AuthMaintenance) SetGrant(ctx context.Context, w siteusage.AccountRef, principalRevision, expected int64, g AuthGrant) error {
	if !mainSubject(w) || principalRevision <= 0 || expected < 0 || g.Scope.Validate() != nil || g.Scope.SiteID != siteusage.HongKongSite ||
		!approval(g.ApprovalRef) || g.DirectoryRead && !g.UsageRead || g.TTL < time.Second || g.TTL > 365*24*time.Hour || g.TTL%time.Second != 0 {
		return ErrAuthCommand
	}
	if g.Active {
		if e := a.requireMain(ctx, w); e != nil {
			return e
		}
	}
	return authCommand(ctx, a.DB, func(ctx context.Context, tx *sql.Tx) error {
		return setGrantTx(ctx, tx, w, principalRevision, expected, g)
	})
}

func setGrantTx(ctx context.Context, tx *sql.Tx, w siteusage.AccountRef, principalRevision, expected int64, g AuthGrant) error {
	if e := lockAuthPrincipal(ctx, tx, w, principalRevision, g.Active || expected == 0); e != nil {
		return e
	}
	if !g.Active && expected > 0 {
		// Pure revocation preserves capabilities and expiry. A paused subject
		// can lose an existing grant but cannot use this path to extend one.
		r, e := tx.ExecContext(ctx, `UPDATE site_usage.auth_grants SET revision=revision+1,active=false,approval_ref=$6
 WHERE main_epoch=$1 AND user_id=$2 AND site_id=$3 AND source_epoch=$4 AND revision=$5`,
			w.SourceEpoch, w.UserID, g.Scope.SiteID, g.Scope.SourceEpoch, expected, g.ApprovalRef)
		if e != nil {
			return e
		}
		n, e := r.RowsAffected()
		if e != nil {
			return e
		}
		if n != 1 {
			return ErrAuthConflict
		}
		return nil
	}
	args := []any{w.SourceEpoch, w.UserID, g.Scope.SiteID, g.Scope.SourceEpoch, g.Active, g.UsageRead, g.DirectoryRead, int64(g.TTL / time.Second), g.ApprovalRef}
	var r sql.Result
	var e error
	if expected == 0 {
		r, e = tx.ExecContext(ctx, `INSERT INTO site_usage.auth_grants
 VALUES($1,$2,$3,$4,1,$5,$6,$7,clock_timestamp()+$8*interval '1 second',$9) ON CONFLICT DO NOTHING`, args...)
	} else {
		args = append(args, expected)
		r, e = tx.ExecContext(ctx, `UPDATE site_usage.auth_grants SET revision=revision+1,active=$5,usage_read=$6,directory_read=$7,
 expires_at=clock_timestamp()+$8*interval '1 second',approval_ref=$9
 WHERE main_epoch=$1 AND user_id=$2 AND site_id=$3 AND source_epoch=$4 AND revision=$10`, args...)
	}
	if e != nil {
		return e
	}
	n, e := r.RowsAffected()
	if e != nil {
		return e
	}
	if n != 1 {
		return ErrAuthConflict
	}
	return nil
}
