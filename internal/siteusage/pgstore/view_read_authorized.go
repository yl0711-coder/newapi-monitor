package pgstore

import (
	"context"
	"database/sql"
	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"time"
)

type ViewRevisionReader interface {
	LoadViewRevision(context.Context, su.Scope) (ViewRevision, error)
}

// ControlledViewReader is backed by the dedicated report/ops capability, never
// the writer or schema owner. It uses no primary/main or legacy fallback.
type ControlledViewReader struct {
	DB *sql.DB
}

func (r ControlledViewReader) LoadViewRevision(ctx context.Context, s su.Scope) (ViewRevision, error) {
	return ReadViewRevision(ctx, r.DB, s)
}

type authorizedViewResult[T any] struct {
	Value    T
	Revision ViewRevision
}

// WithAuthorizedViewRead composes both fresh authorization reviews with fresh
// revision reads. Its callback must buffer results, never stream or write.
// expected is only a server-verified snapshot's revision component. This does
// not validate its TTL or generation/query manifest; those remain H05/H06.
func WithAuthorizedViewRead[T any](ctx context.Context, a su.AuthorizationAuthority, b su.SessionBinding, s su.Scope, directory bool,
	views ViewRevisionReader, expected *ViewRevision, read func(context.Context, ViewRevision) (T, error)) (T, ViewRevision, error) {
	var zero T
	if views == nil || read == nil {
		return zero, ViewRevision{}, ErrVersionReference
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	out, e := su.WithAuthorizedRead(ctx, a, b, s, directory, func(ctx context.Context) (authorizedViewResult[T], error) {
		var empty authorizedViewResult[T]
		before, e := views.LoadViewRevision(ctx, s)
		if e != nil {
			return empty, e
		}
		if before.Scope != s {
			return empty, ErrVersionReference
		}
		if e = CheckViewRevision(before, before, directory); e != nil {
			return empty, e
		}
		baseline := before
		if expected != nil {
			baseline = *expected
			if e = CheckViewRevision(baseline, before, directory); e != nil {
				return empty, e
			}
		}
		value, e := read(ctx, baseline)
		if e != nil {
			return empty, e
		}
		after, e := views.LoadViewRevision(ctx, s)
		if e != nil {
			return empty, e
		}
		if e = CheckViewRevision(baseline, after, directory); e != nil {
			return empty, e
		}
		return authorizedViewResult[T]{Value: value, Revision: baseline}, nil
	})
	if e != nil {
		return zero, ViewRevision{}, e
	}
	// A fresh revision read brackets the final slow primary qualification.
	// This is the local delivery decision point, not atomic HTTP delivery.
	final, e := views.LoadViewRevision(ctx, s)
	if e != nil {
		return zero, ViewRevision{}, e
	}
	if e = CheckViewRevision(out.Revision, final, directory); e != nil {
		return zero, ViewRevision{}, e
	}
	if ctx.Err() != nil {
		return zero, ViewRevision{}, su.ErrAuthorityUnavailable
	}
	return out.Value, out.Revision, nil
}
