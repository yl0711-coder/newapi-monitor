package store

import (
	"context"
	"database/sql"
	"errors"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"time"
)

var _ ident.Backend = (*Store)(nil)

// Lookup reads current account, agency, grant and recovery state in the same
// database snapshot. It never changes sessions, grants, policies or counters.
func (s *Store) Lookup(ctx context.Context, tokenDigest string) (ident.Session, error) {
	var out ident.Session
	e := s.Read(ctx, func(tx *sql.Tx) error {
		var e error
		out, e = ReadIdentitySession(ctx, tx, tokenDigest)
		return e
	})
	return out, e
}

// ReadIdentitySession is also used inside an application's authorized write
// transaction immediately before identity.Proof.Check.
func ReadIdentitySession(ctx context.Context, q queryer, tokenDigest string) (ident.Session, error) {
	var out ident.Session
	if !validDigest(tokenDigest) {
		return out, ident.ErrUnauthenticated
	}
	var expires, issued int64
	e := q.QueryRowContext(ctx, `SELECT s.id,s.realm,coalesce(s.staff_id,s.principal_id),
  CASE WHEN s.realm='staff' THEN st.person_id ELSE '' END,
  CASE WHEN s.realm='agent' THEN p.agency_id ELSE '' END,
  CASE WHEN s.realm='staff' THEN g.scope_ref ELSE '' END,
  CASE WHEN s.realm='staff' THEN st.site_id ELSE '' END,
  CASE WHEN s.realm='staff' THEN st.source_epoch ELSE '' END,
  CASE WHEN s.realm='staff' THEN st.user_id ELSE 0 END,
  CASE WHEN s.realm='staff' THEN st.enabled AND v.staff_id IS NOT NULL AND v.scope_ref=g.scope_ref AND sc.sealed=1 ELSE p.enabled END,
  CASE WHEN s.realm='agent' THEN a.enabled ELSE 0 END,
  CASE WHEN s.realm='staff' THEN g.capabilities ELSE 512 END,
  s.issued_grant_revision,
  CASE WHEN s.realm='staff' THEN st.grant_revision ELSE p.grant_revision END,
  s.issued_credential_revision,
  CASE WHEN s.realm='staff' THEN st.credential_revision ELSE p.credential_revision END,
  s.issued_authority_version,s.bound_monitor_digest,s.recovery_id,r.incarnation,r.state,s.expires_at,s.issued_agency_revision,coalesce(a.revision,0),s.issued_at,
  coalesce(v.valid_from,0),coalesce(v.valid_until,0)
  FROM ref_session s
  LEFT JOIN ref_staff st ON st.id=s.staff_id
  LEFT JOIN ref_grant_rev g ON g.staff_id=st.id AND g.revision=st.grant_revision
  LEFT JOIN ref_grant_validity v ON v.staff_id=g.staff_id AND v.revision=g.revision
  LEFT JOIN ref_scope sc ON sc.id=g.scope_ref
  LEFT JOIN ref_principal p ON p.id=s.principal_id
  LEFT JOIN ref_agency a ON a.id=p.agency_id
  JOIN ref_recovery r ON r.singleton=1
  WHERE s.token_digest=?`, tokenDigest).Scan(
		&out.ID, &out.Realm, &out.PrincipalID, &out.PersonID, &out.AgencyID, &out.ScopeRef,
		&out.Subject.SiteID, &out.Subject.SourceEpoch, &out.Subject.UserID, &out.Enabled, &out.AgencyEnabled, &out.Capabilities,
		&out.IssuedGrantRevision, &out.GrantRevision, &out.IssuedCredentialRevision, &out.CredentialRevision, &out.IssuedAuthorityVersion,
		&out.BoundMonitorDigest, &out.IssuedRecoveryID, &out.RecoveryID, &out.RecoveryState, &expires, &out.IssuedAgencyRevision, &out.AgencyRevision, &issued,
		&out.GrantValidFrom, &out.GrantValidUntil)
	if errors.Is(e, sql.ErrNoRows) {
		return ident.Session{}, ident.ErrUnauthenticated
	}
	if e != nil {
		return ident.Session{}, e
	}
	out.ExpiresAt = time.Unix(expires, 0)
	out.IssuedAt = time.Unix(issued, 0)
	return out, nil
}
