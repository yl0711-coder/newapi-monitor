package pgstore

import (
	"context"
	"database/sql"
	"errors"
	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"time"
)

// VersionedMainIdentity must read the registered primary source. Never derive
// SourceRevision from role/status, a timestamp, a directory or a replica.
type VersionedMainIdentity interface {
	LiveMainIdentity
	ReadMainQualification(context.Context, su.AccountRef) (su.MainQualification, error)
}

// CreateQualifiedSession is called after trusted login establishes the stable
// subject and source credential, never with a client-supplied revision. It
// writes the source binding atomically with the session, leaving old sessions
// unbound. Primary-source drift after validation cannot make that old binding
// usable: QualifiedAuthority independently checks it on every read.
func (a AuthMaintenance) CreateQualifiedSession(ctx context.Context, c su.MainCredential, principalRevision int64, id string, ttl time.Duration) (su.SessionBinding, error) {
	var zero su.SessionBinding
	m, ok := a.Main.(VersionedMainIdentity)
	if !ok {
		return zero, su.ErrAuthorityUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	q, e := m.ReadMainQualification(ctx, c.Subject)
	if e != nil {
		return zero, qualificationError(e)
	}
	if e = su.CheckMainQualification(c, q, 10); e != nil {
		return zero, e
	}
	return a.createSession(ctx, c.Subject, principalRevision, id, ttl, &c)
}

// QualifiedAuthority is the required authority for new HK reads. ledgerAuthority
// is a legacy ledger primitive, not a safe replacement for this source binding.
// No HTTP/login route is enabled here. Primary-source qualification coverage and
// a trusted existing Monitor session adapter still require integration testing.
type QualifiedAuthority struct {
	DB   *sql.DB
	Main VersionedMainIdentity
}

func (a QualifiedAuthority) LoadAuthorization(ctx context.Context, b su.SessionBinding, s su.Scope) (su.AuthorizationState, error) {
	var zero su.AuthorizationState
	if a.DB == nil || a.Main == nil || !mainSubject(b.Subject) {
		return zero, su.ErrAuthorityUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	// Use the auth-read identity; session source rows are permanent. A missing
	// binding never falls back to current source qualification or cookie role.
	var revision int64
	e := a.DB.QueryRowContext(ctx, `SELECT v.source_revision FROM site_usage.auth_session_sources v
 JOIN site_usage.auth_sessions ss USING(session_id)
 WHERE ss.session_id=$1 AND ss.main_epoch=$2 AND ss.user_id=$3 AND ss.revision=$4`,
		b.SessionID, b.Subject.SourceEpoch, b.Subject.UserID, b.SessionVersion).Scan(&revision)
	if errors.Is(e, sql.ErrNoRows) {
		return zero, su.ErrUnauthenticated
	}
	if e != nil {
		return zero, su.ErrAuthorityUnavailable
	}
	q, e := a.Main.ReadMainQualification(ctx, b.Subject)
	if e != nil {
		return zero, qualificationError(e)
	}
	if e = su.CheckMainQualification(su.MainCredential{Subject: b.Subject, SourceRevision: revision}, q, 10); e != nil {
		return zero, e
	}
	if s.Validate() != nil || s.SiteID != su.HongKongSite {
		return zero, su.ErrForbidden
	}
	return (ledgerAuthority{DB: a.DB}).loadLedger(ctx, b, s, true)
}

func qualificationError(e error) error {
	if errors.Is(e, su.ErrUnauthenticated) {
		return su.ErrUnauthenticated
	}
	if errors.Is(e, su.ErrForbidden) {
		return su.ErrForbidden
	}
	return su.ErrAuthorityUnavailable
}
