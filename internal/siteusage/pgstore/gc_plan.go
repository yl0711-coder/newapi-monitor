package pgstore

import (
	"context"
	"database/sql"
	"errors"
	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"time"
)

var ErrGCPolicy = errors.New("invalid bounded GC preview policy")

type GCPolicy struct {
	Revision   string
	MinimumAge time.Duration
}
type GCBudget struct {
	MaxObjects        int
	MaxEstimatedBytes int64
	After             *VersionRef
}
type GCPlan struct {
	EligibleByKind                             map[string]int
	OldestEligibleAge                          time.Duration
	Scope                                      su.Scope
	PolicyRevision                             string
	AsOf                                       time.Time
	Examined, Eligible, UnknownPayloadVersions int
	KnownPayloadBytes                          int64
	Skipped                                    map[string]int
	Truncated                                  bool
	Resume                                     *VersionRef
}

func (p GCPolicy) valid() bool {
	return authReference.MatchString(p.Revision) && p.MinimumAge >= 24*time.Hour && p.MinimumAge <= 365*24*time.Hour && p.MinimumAge%time.Second == 0
}

// PlanGC is maintenance-only and bounded; it writes no run/hold/purge marker,
// acquires no writer lease, emits no object list, and grants no deletion rights.
// Each page is a new consistent read; pagination is NOT a frozen purge manifest.
func (w *Writer) PlanGC(ctx context.Context, p GCPolicy, b GCBudget) (GCPlan, error) {
	var zero GCPlan
	if !p.valid() || b.MaxObjects < 1 || b.MaxObjects > 500 || b.MaxEstimatedBytes < 1 || b.MaxEstimatedBytes > 64*1024*1024 {
		return zero, ErrGCPolicy
	}
	kind := ""
	var a1, a2 int64
	if b.After != nil {
		if !b.After.valid() || b.After.Scope != w.scope {
			return zero, ErrGCPolicy
		}
		kind = b.After.Kind
		if kind == "build" {
			a1 = b.After.HourStart
			a2 = b.After.Generation
		} else {
			a1 = b.After.Term
			a2 = b.After.Sequence
		}
	}
	ctx, cancel := context.WithTimeout(ctx, w.budget.TransactionTimeout)
	defer cancel()
	tx, e := w.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if e != nil {
		return zero, e
	}
	defer func() { _ = tx.Rollback() }()
	var gate bool
	if e = tx.QueryRowContext(ctx, "SELECT pg_try_advisory_xact_lock_shared($1)", MigrationLock).Scan(&gate); e != nil {
		return zero, e
	}
	if !gate {
		return zero, ErrMigrationBusy
	}
	steps, e := loadMigrations(migrationFiles)
	if e != nil {
		return zero, e
	}
	n, e := history(ctx, tx, steps, false)
	if e != nil {
		return zero, e
	}
	if n != len(steps) {
		return zero, ErrVersion
	}
	out := GCPlan{Scope: w.scope, PolicyRevision: p.Revision, Skipped: map[string]int{}, EligibleByKind: map[string]int{}}
	if e = tx.QueryRowContext(ctx, "SELECT clock_timestamp()").Scan(&out.AsOf); e != nil {
		return zero, e
	}
	rows, e := tx.QueryContext(ctx, gcPreviewSQL, w.scope.SiteID, w.scope.SourceEpoch, b.MaxObjects+1, kind, a1, a2)
	if e != nil {
		return zero, e
	}
	for rows.Next() {
		if out.Examined >= b.MaxObjects {
			out.Truncated = true
			break
		}
		var k, state string
		var x, y int64
		var terminal sql.NullTime
		var current, held, proof bool
		var payload sql.NullInt64
		if e = rows.Scan(&k, &x, &y, &state, &terminal, &current, &held, &proof, &payload); e != nil {
			rows.Close()
			return zero, e
		}
		ref := VersionRef{Scope: w.scope, Kind: k}
		if k == "build" {
			ref.HourStart = x
			ref.Generation = y
		} else {
			ref.Term = x
			ref.Sequence = y
		}
		reason := ""
		switch {
		case current:
			reason = "current_or_running"
		case state == "purging" || state == "purged":
			reason = "already_reclaiming"
		case k == "build" && state != "retired" && state != "failed":
			reason = "not_terminal"
		case k == "directory" && state != "accepted" && state != "rejected":
			reason = "not_terminal"
		case !terminal.Valid || terminal.Time.After(out.AsOf) || terminal.Time.After(out.AsOf.Add(-p.MinimumAge)):
			reason = "retention_window"
		case held:
			reason = "held"
		case !proof:
			reason = "evidence_unknown"
		}
		if reason != "" {
			out.Examined++
			out.Resume = &ref
			out.Skipped[reason]++
			continue
		}
		if payload.Valid && payload.Int64 > b.MaxEstimatedBytes-out.KnownPayloadBytes {
			if payload.Int64 > b.MaxEstimatedBytes {
				out.Examined++
				out.Resume = &ref
				out.Skipped["object_byte_budget"]++
				continue
			}
			// Not consumed: the next page has its full byte allowance.
			out.Skipped["page_byte_budget"]++
			out.Truncated = true
			break
		}
		out.Examined++
		out.Resume = &ref
		out.Eligible++
		out.EligibleByKind[k]++
		if age := out.AsOf.Sub(terminal.Time); age > out.OldestEligibleAge {
			out.OldestEligibleAge = age
		}
		if payload.Valid {
			out.KnownPayloadBytes += payload.Int64
		} else {
			out.UnknownPayloadVersions++
		}
	}
	e = rows.Err()
	rows.Close()
	if e != nil {
		return zero, e
	}
	if e = tx.Commit(); e != nil {
		return zero, e
	}
	if !out.Truncated {
		out.Resume = nil
	}
	return out, nil
}

// MATERIALIZED bounded key windows precede the joins/size estimates. Even with
// a large fact history, only metadata windows plus at most 32 chunks per sampled
// directory are examined here. No facts, names or receipt bodies are selected.
const gcPreviewSQL = `WITH
 bw AS MATERIALIZED(SELECT b.* FROM site_usage.builds b WHERE site_id=$1 AND source_epoch=$2
 AND ($4::text='' OR $4='build' AND (hour_start,generation)>($5::bigint,$6::bigint))
 ORDER BY hour_start,generation LIMIT $3),
 dw AS MATERIALIZED(SELECT r.* FROM site_usage.directory_runs r WHERE site_id=$1 AND source_epoch=$2
 AND ($4::text IN ('','build') OR $4='directory' AND (term,seq)>($5::bigint,$6::bigint))
 ORDER BY term,seq LIMIT $3),
 sample AS(
 SELECT 'build'::text kind,b.hour_start a,b.generation z,b.state,
 coalesce(b.retired_at,b.finished_at) terminal,
 coalesce(h.current_gen=b.generation OR h.running_gen=b.generation,false) current_version,
 EXISTS(SELECT 1 FROM site_usage.build_holds f WHERE (f.site_id,f.source_epoch,f.hour_start,f.generation)=(b.site_id,b.source_epoch,b.hour_start,b.generation) AND released_at IS NULL) held,
 true proof,NULL::bigint payload
 FROM bw b JOIN site_usage.hour_state h USING(site_id,source_epoch,hour_start)
 UNION ALL
 SELECT 'directory',r.term,r.seq,
 CASE WHEN p.state IN ('purging','purged') THEN p.state ELSE r.status END,
 r.finished_at,
 EXISTS(SELECT 1 FROM site_usage.directory_head h WHERE (h.site_id,h.source_epoch,h.term,h.seq)=(r.site_id,r.source_epoch,r.term,r.seq)),
 EXISTS(SELECT 1 FROM site_usage.directory_holds f WHERE f.site_id=r.site_id AND f.source_epoch=r.source_epoch AND (f.term,f.seq)>=(r.term,r.seq) AND released_at IS NULL
 AND ((f.term,f.seq)=(r.term,r.seq) OR r.status<>'rejected' OR EXISTS(SELECT 1 FROM site_usage.profile_versions pv WHERE (pv.site_id,pv.source_epoch,pv.term,pv.seq)=(r.site_id,r.source_epoch,r.term,r.seq)))),
 p.state='intact' AND p.evidence_ref IS NOT NULL AND (r.status='rejected' OR p.published_at IS NOT NULL),
 (SELECT coalesce(sum(octet_length(c.payload)::bigint),0)::bigint FROM site_usage.directory_chunks c WHERE (c.site_id,c.source_epoch,c.term,c.seq)=(r.site_id,r.source_epoch,r.term,r.seq))
 FROM dw r LEFT JOIN site_usage.directory_payload_state p USING(site_id,source_epoch,term,seq)
 )
 SELECT kind,a,z,state,terminal,current_version,held,coalesce(proof,false),payload FROM sample ORDER BY kind,a,z LIMIT $3`
