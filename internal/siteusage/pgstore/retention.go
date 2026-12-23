package pgstore

import (
	"context"
	"database/sql"
	"errors"
	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"sort"
	"time"
)

var ErrVersionReference = errors.New("invalid scoped version reference")
var ErrVersionProtected = errors.New("version is protected or payload state is unknown")
var ErrHoldConflict = errors.New("hold reference already registered differently or released")

type VersionRef struct {
	Scope                                 su.Scope
	Kind                                  string // build or directory
	HourStart, Generation, Term, Sequence int64
}

func (v VersionRef) valid() bool {
	if v.Scope.Validate() != nil {
		return false
	}
	switch v.Kind {
	case "build":
		return v.HourStart >= 0 && v.HourStart%3600 == 0 && v.Generation > 0 && v.Term == 0 && v.Sequence == 0
	case "directory":
		return v.Term > 0 && v.Sequence > 0 && v.HourStart == 0 && v.Generation == 0
	default:
		return false
	}
}

type HoldSpec struct {
	Kind, RefID, OwnerRef string
	ReviewAt              time.Time
}
type HoldRelease struct{ Kind, RefID, OwnerRef, EvidenceRef string }

func holdKind(s string) bool {
	return s == "verify" || s == "restore" || s == "export" || s == "review"
}
func (s HoldSpec) valid() bool {
	return holdKind(s.Kind) && authReference.MatchString(s.RefID) && authReference.MatchString(s.OwnerRef) && !s.ReviewAt.IsZero() && s.ReviewAt.Year() >= 1970 && s.ReviewAt.Year() <= 9999 && s.ReviewAt.Nanosecond()%1000 == 0
}
func (s HoldRelease) valid() bool {
	return holdKind(s.Kind) && authReference.MatchString(s.RefID) && authReference.MatchString(s.OwnerRef) && authReference.MatchString(s.EvidenceRef)
}

func (w *Writer) orderedVersions(refs []VersionRef) ([]VersionRef, error) {
	if len(refs) == 0 || len(refs) > 100 {
		return nil, ErrVersionReference
	}
	out := append([]VersionRef(nil), refs...)
	for _, v := range out {
		if !v.valid() || v.Scope != w.scope {
			return nil, ErrVersionReference
		}
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.Kind != b.Kind {
			return a.Kind == "build"
		}
		if a.HourStart != b.HourStart {
			return a.HourStart < b.HourStart
		}
		if a.Generation != b.Generation {
			return a.Generation < b.Generation
		}
		if a.Term != b.Term {
			return a.Term < b.Term
		}
		return a.Sequence < b.Sequence
	})
	for i := 1; i < len(out); i++ {
		if out[i] == out[i-1] {
			return nil, ErrVersionReference
		}
	}
	return out, nil
}

// All long-task references use the writer fence and the same sorted lock
// order as future GC. Holds never grant read rights or extend a snapshot TTL.
func (w *Writer) HoldVersions(ctx context.Context, lease Lease, refs []VersionRef, s HoldSpec) error {
	if !s.valid() {
		return ErrHoldConflict
	}
	ordered, e := w.orderedVersions(refs)
	if e != nil {
		return e
	}
	return w.withWriterTx(ctx, lease, func(ctx context.Context, tx *sql.Tx) error {
		for _, v := range ordered {
			if e := holdVersion(ctx, tx, v, s); e != nil {
				return e
			}
		}
		return nil
	})
}
func (w *Writer) ReleaseHolds(ctx context.Context, lease Lease, refs []VersionRef, s HoldRelease) error {
	if !s.valid() {
		return ErrHoldConflict
	}
	ordered, e := w.orderedVersions(refs)
	if e != nil {
		return e
	}
	return w.withWriterTx(ctx, lease, func(ctx context.Context, tx *sql.Tx) error {
		for _, v := range ordered {
			if _, e := lockVersion(ctx, tx, v); e != nil {
				return e
			}
			table, key, a := holdKey(v)
			a = append(a, s.Kind, s.RefID)
			var owner string
			var released sql.NullTime
			var evidence sql.NullString
			e := tx.QueryRowContext(ctx, "SELECT owner_ref,released_at,release_evidence FROM "+table+" WHERE "+key+" AND kind=$5 AND ref_id=$6 FOR UPDATE", a...).Scan(&owner, &released, &evidence)
			if errors.Is(e, sql.ErrNoRows) {
				return ErrHoldConflict
			}
			if e != nil {
				return e
			}
			if owner != s.OwnerRef {
				return ErrHoldConflict
			}
			if released.Valid {
				if evidence.String != s.EvidenceRef {
					return ErrHoldConflict
				}
				continue
			}
			a = append(a, s.EvidenceRef)
			if _, e = tx.ExecContext(ctx, "UPDATE "+table+" SET released_at=clock_timestamp(),release_evidence=$7 WHERE "+key+" AND kind=$5 AND ref_id=$6", a...); e != nil {
				return e
			}
		}
		return nil
	})
}
func holdKey(v VersionRef) (string, string, []any) {
	a := []any{v.Scope.SiteID, v.Scope.SourceEpoch}
	if v.Kind == "build" {
		return "site_usage.build_holds", "site_id=$1 AND source_epoch=$2 AND hour_start=$3 AND generation=$4", append(a, v.HourStart, v.Generation)
	}
	return "site_usage.directory_holds", "site_id=$1 AND source_epoch=$2 AND term=$3 AND seq=$4", append(a, v.Term, v.Sequence)
}
func lockVersion(ctx context.Context, tx *sql.Tx, v VersionRef) (string, error) {
	var state string
	if v.Kind == "build" {
		var h int64
		if e := tx.QueryRowContext(ctx, "SELECT hour_start FROM site_usage.hour_state WHERE site_id=$1 AND source_epoch=$2 AND hour_start=$3 FOR UPDATE", v.Scope.SiteID, v.Scope.SourceEpoch, v.HourStart).Scan(&h); e != nil {
			if errors.Is(e, sql.ErrNoRows) {
				return "", ErrVersionReference
			}
			return "", e
		}
		e := tx.QueryRowContext(ctx, "SELECT state FROM site_usage.builds WHERE site_id=$1 AND source_epoch=$2 AND hour_start=$3 AND generation=$4 FOR UPDATE", v.Scope.SiteID, v.Scope.SourceEpoch, v.HourStart, v.Generation).Scan(&state)
		if errors.Is(e, sql.ErrNoRows) {
			return "", ErrVersionReference
		}
		return state, e
	}
	// Holds and purge markers lock the same prefix in ascending version order.
	rows, e := tx.QueryContext(ctx, "SELECT term,seq,state FROM site_usage.directory_payload_state WHERE site_id=$1 AND source_epoch=$2 AND (term,seq)<=($3,$4) ORDER BY term,seq FOR UPDATE", v.Scope.SiteID, v.Scope.SourceEpoch, v.Term, v.Sequence)
	if e != nil {
		return "", e
	}
	for rows.Next() {
		var term, seq int64
		var st string
		if e = rows.Scan(&term, &seq, &st); e != nil {
			rows.Close()
			return "", e
		}
		if term == v.Term && seq == v.Sequence {
			state = st
		}
	}
	e = rows.Err()
	rows.Close()
	if e != nil {
		return "", e
	}
	if state == "" {
		return "", ErrVersionProtected
	}
	if errors.Is(e, sql.ErrNoRows) {
		return "", ErrVersionProtected
	}
	return state, e
}
func holdVersion(ctx context.Context, tx *sql.Tx, v VersionRef, s HoldSpec) error {
	state, e := lockVersion(ctx, tx, v)
	if e != nil {
		return e
	}
	if state == "purging" || state == "purged" {
		return ErrVersionProtected
	}
	if v.Kind == "directory" {
		var bad bool
		e = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM site_usage.directory_runs r
 LEFT JOIN site_usage.directory_payload_state p USING(site_id,source_epoch,term,seq)
 WHERE r.site_id=$1 AND r.source_epoch=$2 AND (r.term,r.seq)<=($3,$4)
 AND (r.status<>'rejected' OR p.state IS NULL OR p.evidence_ref IS NULL OR EXISTS(SELECT 1 FROM site_usage.profile_versions pv
 WHERE (pv.site_id,pv.source_epoch,pv.term,pv.seq)=(r.site_id,r.source_epoch,r.term,r.seq)))
 AND (p.state IS NULL OR p.state IN ('purging','purged')))`, v.Scope.SiteID, v.Scope.SourceEpoch, v.Term, v.Sequence).Scan(&bad)
		if e != nil {
			return e
		}
		if bad {
			return ErrVersionProtected
		}
	}
	table, key, a := holdKey(v)
	a = append(a, s.Kind, s.RefID)
	var owner string
	var review time.Time
	var released sql.NullTime
	e = tx.QueryRowContext(ctx, "SELECT owner_ref,review_at,released_at FROM "+table+" WHERE "+key+" AND kind=$5 AND ref_id=$6", a...).Scan(&owner, &review, &released)
	if e == nil {
		if owner != s.OwnerRef || !review.Equal(s.ReviewAt) || released.Valid {
			return ErrHoldConflict
		}
		return nil
	}
	if !errors.Is(e, sql.ErrNoRows) {
		return e
	}
	a = append(a, s.OwnerRef, s.ReviewAt)
	_, e = tx.ExecContext(ctx, "INSERT INTO "+table+" VALUES($1,$2,$3,$4,$5,$6,$7,clock_timestamp(),$8,NULL,NULL)", a...)
	return e
}
