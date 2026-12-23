package pgstore

import (
	"context"
	"database/sql"
	"errors"
	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"time"
)

// ReadMainQualification requires the source's auth_version column. No fallback
// to the legacy boolean query is allowed. Deployment identity/epoch registration
// and source write-path coverage still need independent validation.
func (m MainSQLIdentity) ReadMainQualification(ctx context.Context, w su.AccountRef) (su.MainQualification, error) {
	var zero su.MainQualification
	if m.DB == nil || w.RequireKnown() != nil || w.SiteID != su.MainSite || w.SourceEpoch != m.Epoch {
		return zero, su.ErrAuthorityUnavailable
	}
	placeholder := "$1"
	switch m.Dialect {
	case "postgres":
	case "mysql":
		placeholder = "?"
	default:
		return zero, su.ErrAuthorityUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	q := su.MainQualification{Subject: w}
	var id int64
	var status int
	e := m.DB.QueryRowContext(ctx, "SELECT id,role,status,auth_version FROM users WHERE id="+placeholder+" AND deleted_at IS NULL", w.UserID).Scan(&id, &q.Role, &status, &q.SourceRevision)
	if errors.Is(e, sql.ErrNoRows) {
		return zero, su.ErrUnauthenticated
	}
	if e != nil || id != w.UserID || q.SourceRevision <= 0 {
		return zero, su.ErrAuthorityUnavailable
	}
	q.Enabled = status == 1
	return q, nil
}
