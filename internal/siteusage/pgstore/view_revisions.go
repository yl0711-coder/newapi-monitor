package pgstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

var ErrRevisionConflict = errors.New("view revision command conflicts")
var ErrViewBlocked = errors.New("site usage view blocked")
var ErrViewRevoked = errors.New("site usage view revoked")
var ErrDirectoryRevoked = errors.New("site usage directory revoked")
var ErrViewRecovered = errors.New("site usage recovery revision changed")

type ViewRevision struct {
	Scope                                            su.Scope
	Control, Visibility, Directory, Global, Recovery int64
	BlockedReason                                    string
}

func (v ViewRevision) valid() bool {
	return v.Scope.Validate() == nil && v.Control > 0 && v.Visibility > 0 && v.Directory > 0 && v.Global > 0 && v.Recovery > 0
}

// This is only the revocation component of a future server-verified snapshot.
// It does not authorize reads, issue tokens, bind generations or extend TTL.
func CheckViewRevision(held, current ViewRevision, directory bool) error {
	if !held.valid() || !current.valid() || held.Scope != current.Scope {
		return ErrVersionReference
	}
	if current.BlockedReason != "" {
		return ErrViewBlocked
	}
	if held.Recovery != current.Recovery {
		return ErrViewRecovered
	}
	if held.Global != current.Global {
		return ErrViewRevoked
	}
	if directory && held.Directory != current.Directory {
		return ErrDirectoryRevoked
	}
	return nil // ordinary visibility changes intentionally do not invalidate
}
func (w *Writer) EnsureViewState(ctx context.Context, lease Lease) error {
	return w.withWriterTx(ctx, lease, func(ctx context.Context, tx *sql.Tx) error {
		_, e := tx.ExecContext(ctx, "INSERT INTO site_usage.view_state(site_id,source_epoch) VALUES($1,$2) ON CONFLICT DO NOTHING", w.scope.SiteID, w.scope.SourceEpoch)
		return e
	})
}

type ViewChange struct {
	ID, Action, OwnerRef, ApprovalRef, BlockedReason string
	ExpectedControl                                  int64
}

func (c ViewChange) valid() bool {
	if !authReference.MatchString(c.ID) || !authReference.MatchString(c.OwnerRef) || !approval(c.ApprovalRef) || c.ExpectedControl <= 0 {
		return false
	}
	if c.Action == "block" {
		return authReference.MatchString(c.BlockedReason)
	}
	return c.BlockedReason == "" && (c.Action == "unblock" || c.Action == "global" || c.Action == "directory" || c.Action == "recovery")
}
func viewRevisionRow(ctx context.Context, q authReceiptQuery, s su.Scope, lock bool) (ViewRevision, error) {
	v := ViewRevision{Scope: s}
	suffix := ""
	if lock {
		suffix = " FOR UPDATE"
	}
	e := q.QueryRowContext(ctx, "SELECT control_rev,visibility_rev,directory_revoke_rev,revoke_rev,recovery_rev,coalesce(blocked_reason,'') FROM site_usage.view_state WHERE site_id=$1 AND source_epoch=$2"+suffix, s.SiteID, s.SourceEpoch).Scan(&v.Control, &v.Visibility, &v.Directory, &v.Global, &v.Recovery, &v.BlockedReason)
	if errors.Is(e, sql.ErrNoRows) {
		return ViewRevision{}, ErrVersionReference
	}
	return v, e
}

// ReviseView returns a durable original result on same-ID/same-content replay.
func (w *Writer) ReviseView(ctx context.Context, lease Lease, c ViewChange) (ViewRevision, bool, error) {
	var result ViewRevision
	replay := false
	if !c.valid() {
		return result, false, ErrRevisionConflict
	}
	encoded, _ := json.Marshal(c)
	digest := sha256.Sum256(encoded)
	e := w.withWriterTx(ctx, lease, func(ctx context.Context, tx *sql.Tx) error {
		before, e := viewRevisionRow(ctx, tx, w.scope, true)
		if e != nil {
			return e
		}
		var prior, body []byte
		e = tx.QueryRowContext(ctx, "SELECT body_digest,result FROM site_usage.view_revisions WHERE site_id=$1 AND source_epoch=$2 AND command_id=$3", w.scope.SiteID, w.scope.SourceEpoch, c.ID).Scan(&prior, &body)
		if e == nil {
			if !bytes.Equal(prior, digest[:]) || json.Unmarshal(body, &result) != nil || result.Scope != w.scope {
				return ErrRevisionConflict
			}
			replay = true
			return nil
		}
		if !errors.Is(e, sql.ErrNoRows) {
			return e
		}
		if before.Control != c.ExpectedControl {
			return ErrRevisionConflict
		}
		column := "revoke_rev"
		switch c.Action {
		case "directory":
			column = "directory_revoke_rev"
		case "recovery":
			column = "recovery_rev"
		}
		query := "UPDATE site_usage.view_state SET control_rev=control_rev+1," + column + "=" + column + "+1"
		a := []any{w.scope.SiteID, w.scope.SourceEpoch}
		if c.Action == "block" {
			query += ",blocked_reason=$3"
			a = append(a, c.BlockedReason)
		}
		if c.Action == "unblock" {
			query += ",blocked_reason=NULL"
		}
		query += " WHERE site_id=$1 AND source_epoch=$2"
		if _, e = tx.ExecContext(ctx, query, a...); e != nil {
			return e
		}
		result, e = viewRevisionRow(ctx, tx, w.scope, false)
		if e != nil {
			return e
		}
		body, e = json.Marshal(result)
		if e != nil {
			return e
		}
		_, e = tx.ExecContext(ctx, "INSERT INTO site_usage.view_revisions(site_id,source_epoch,command_id,body_digest,action,owner_ref,approval_ref,result) VALUES($1,$2,$3,$4,$5,$6,$7,$8::jsonb)", w.scope.SiteID, w.scope.SourceEpoch, c.ID, digest[:], c.Action, c.OwnerRef, c.ApprovalRef, string(body))
		return e
	})
	if e != nil {
		return ViewRevision{}, false, e
	}
	return result, replay, nil
}

// Publication callers must use this helper in their publication transaction;
// merely advancing visibility is never proof of a complete ready build.
func advanceVisibilityTx(ctx context.Context, tx *sql.Tx, s su.Scope) error {
	r, e := tx.ExecContext(ctx, "UPDATE site_usage.view_state SET visibility_rev=visibility_rev+1 WHERE site_id=$1 AND source_epoch=$2", s.SiteID, s.SourceEpoch)
	if e != nil {
		return e
	}
	n, e := r.RowsAffected()
	if e == nil && n != 1 {
		return ErrVersionReference
	}
	return e
}
