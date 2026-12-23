package pgstore

import (
	"context"
	"database/sql"
	"errors"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"time"
)

// LiveMainIdentity reads the primary identity source, not a delayed directory,
// replica, cookie role or a cached user name. The adapter must reject a source
// epoch mismatch and missing/deleted/disabled subjects.
type LiveMainIdentity interface {
	IsMainAdministrator(context.Context, siteusage.AccountRef) (bool, error)
}

// MainSQLIdentity is a read-only adapter for the existing New API users table.
// DB must be the explicitly registered main primary, never an HK database.
// Registration/DSN approval is an operational prerequisite, not inferred here.
type MainSQLIdentity struct {
	DB      *sql.DB
	Epoch   int64
	Dialect string
}

func (m MainSQLIdentity) IsMainAdministrator(ctx context.Context, who siteusage.AccountRef) (bool, error) {
	if m.DB == nil || who.RequireKnown() != nil || who.SiteID != siteusage.MainSite || who.SourceEpoch != m.Epoch {
		return false, siteusage.ErrAuthorityUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	placeholder := "$1"
	switch m.Dialect {
	case "postgres":
	case "mysql":
		placeholder = "?"
	default:
		return false, siteusage.ErrAuthorityUnavailable
	}
	var id int64
	var role, status int
	err := m.DB.QueryRowContext(ctx, "SELECT id,role,status FROM users WHERE id="+placeholder+" AND deleted_at IS NULL", who.UserID).Scan(&id, &role, &status)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, siteusage.ErrAuthorityUnavailable
	}
	return id == who.UserID && status == 1 && role >= 10, nil
}

// ledgerAuthority resolves current session/grant revisions from PG on each
// call. DB must be a dedicated, approved authentication-read pool; no pool is
// opened here and runtime report/writer roles are not granted auth-table access.
// No production credentials or role provisioning are supplied by this module.
type ledgerAuthority struct {
	DB   *sql.DB
	Main LiveMainIdentity
}

func (a ledgerAuthority) LoadAuthorization(ctx context.Context, b siteusage.SessionBinding, s siteusage.Scope) (siteusage.AuthorizationState, error) {
	var zero siteusage.AuthorizationState
	if a.DB == nil || a.Main == nil || b.Subject.RequireKnown() != nil ||
		b.Subject.SiteID != siteusage.MainSite || b.SessionVersion <= 0 ||
		s.Validate() != nil || s.SiteID != siteusage.HongKongSite {
		return zero, siteusage.ErrAuthorityUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	admin, err := a.Main.IsMainAdministrator(ctx, b.Subject)
	if err != nil {
		return zero, siteusage.ErrAuthorityUnavailable
	}
	return a.loadLedger(ctx, b, s, admin)
}

// Qualified callers reuse their single versioned primary observation.
func (a ledgerAuthority) loadLedger(ctx context.Context, b siteusage.SessionBinding, s siteusage.Scope, admin bool) (siteusage.AuthorizationState, error) {
	var zero siteusage.AuthorizationState
	tx, err := a.DB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelReadCommitted})
	if err != nil {
		return zero, siteusage.ErrAuthorityUnavailable
	}
	defer func() { _ = tx.Rollback() }()
	var owner, actor string
	if err = tx.QueryRowContext(ctx, "SELECT pg_get_userbyid(nspowner),current_user FROM pg_namespace WHERE nspname='site_usage'").Scan(&owner, &actor); err != nil {
		return zero, siteusage.ErrAuthorityUnavailable
	}
	if owner != actor {
		if err = checkAuthRuntime(ctx, tx, true); err != nil {
			return zero, siteusage.ErrAuthorityUnavailable
		}
	}
	steps, err := loadMigrations(migrationFiles)
	if err != nil {
		return zero, siteusage.ErrAuthorityUnavailable
	}
	n, err := history(ctx, tx, steps, false)
	if err != nil || n != len(steps) {
		return zero, siteusage.ErrAuthorityUnavailable
	}
	var state siteusage.AuthorizationState
	state.Binding = b
	state.Scope = s
	err = tx.QueryRowContext(ctx, `SELECT clock_timestamp(),ss.expires_at,coalesce(g.expires_at,ss.expires_at),
 ss.active AND p.active, p.revision, coalesce(g.revision,0),coalesce(g.active,false),coalesce(g.usage_read,false),coalesce(g.directory_read,false)
 FROM site_usage.auth_sessions ss
 JOIN site_usage.auth_principals p USING(main_epoch,user_id)
 LEFT JOIN site_usage.auth_grants g ON g.main_epoch=ss.main_epoch AND g.user_id=ss.user_id AND g.site_id=$5 AND g.source_epoch=$6
 WHERE ss.session_id=$1 AND ss.main_epoch=$2 AND ss.user_id=$3 AND ss.revision=$4
 `, b.SessionID, b.Subject.SourceEpoch, b.Subject.UserID,
		b.SessionVersion, s.SiteID, s.SourceEpoch).Scan(&state.Now, &state.SessionExpiresAt, &state.GrantExpiresAt,
		&state.SessionActive, &state.MainRevision, &state.GrantRevision, &state.GrantActive, &state.UsageRead, &state.DirectoryRead)
	if errors.Is(err, sql.ErrNoRows) {
		return zero, siteusage.ErrUnauthenticated
	}
	if err != nil || tx.Commit() != nil {
		return zero, siteusage.ErrAuthorityUnavailable
	}
	state.MainAdmin = admin
	return state, nil
}
