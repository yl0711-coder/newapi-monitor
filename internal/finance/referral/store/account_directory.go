package store

import (
	"context"
	"database/sql"
	"errors"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"time"
)

type AgencySummary struct {
	ID, Name string
	Enabled  bool
	Revision int64
}
type AccountSummary struct {
	ID, Login          string
	Enabled, Activated bool
	OwnPassword        bool // The partner has chosen a password of their own.
	OriginalPassword   bool // The password set in Monitor exists.
	CredentialRevision int64
	LastLoginAt        int64 // 0 when there was no sign-in yet.
	LastLoginOriginal  bool
}
type DirectoryPage[T any] struct {
	Items []T
	Next  string
}

func directorySession(ctx context.Context, q queryer, token string, proof ident.Proof, need ident.Capability) (ident.Session, error) {
	if proof.Realm() != ident.Staff {
		return ident.Session{}, ident.ErrForbidden
	}
	current, e := ReadIdentitySession(ctx, q, ident.Digest(token))
	if e != nil {
		return current, e
	}
	return current, proof.Check(current, need, time.Now())
}
func directoryLimit(after string, limit int) bool {
	return (after == "" || validID(after)) && limit >= 1 && limit <= 100
}

// Agencies is a scoped directory read, never an implicit right to money or
// account administration. Its keyset page does not scan unrelated agencies.
func (s *Store) Agencies(ctx context.Context, token string, proof ident.Proof, after string, limit int) (DirectoryPage[AgencySummary], error) {
	out := DirectoryPage[AgencySummary]{Items: []AgencySummary{}}
	if !directoryLimit(after, limit) {
		return out, ErrInvalid
	}
	e := s.Read(ctx, func(tx *sql.Tx) error {
		current, e := directorySession(ctx, tx, token, proof, ident.Read)
		if e != nil {
			return e
		}
		rows, e := tx.QueryContext(ctx, `SELECT a.id,a.name,a.enabled,a.revision FROM ref_scope_agency g
 JOIN ref_scope sc ON sc.id=g.scope_ref AND sc.sealed=1 JOIN ref_agency a ON a.id=g.agency_id
 WHERE g.scope_ref=? AND a.id>? ORDER BY a.id LIMIT ?`, current.ScopeRef, after, limit+1)
		if e != nil {
			return e
		}
		defer rows.Close()
		for rows.Next() {
			var a AgencySummary
			if e = rows.Scan(&a.ID, &a.Name, &a.Enabled, &a.Revision); e != nil {
				return e
			}
			out.Items = append(out.Items, a)
		}
		return rows.Err()
	})
	if e != nil {
		return DirectoryPage[AgencySummary]{}, e
	}
	if len(out.Items) > limit {
		out.Items = out.Items[:limit]
		out.Next = out.Items[limit-1].ID
	}
	return out, nil
}

// Accounts returns account metadata only. Hashes, session/activation material,
// recipient evidence and financial grants are deliberately not selectable.
func (s *Store) Accounts(ctx context.Context, token string, proof ident.Proof, agency, after string, limit int) (DirectoryPage[AccountSummary], error) {
	out := DirectoryPage[AccountSummary]{Items: []AccountSummary{}}
	if !validID(agency) || !directoryLimit(after, limit) {
		return out, ErrInvalid
	}
	e := s.Read(ctx, func(tx *sql.Tx) error {
		current, e := directorySession(ctx, tx, token, proof, ident.Grant)
		if e != nil {
			return e
		}
		if e = accountAgencyAccess(ctx, tx, current, agency); e != nil {
			return e
		}
		rows, e := tx.QueryContext(ctx, `SELECT id,login_norm,enabled,password_record<>'',EXISTS(SELECT 1 FROM ref_principal_original o WHERE o.principal_id=ref_principal.id),credential_revision FROM ref_principal
 WHERE agency_id=? AND id>? ORDER BY id LIMIT ?`, agency, after, limit+1)
		if e != nil {
			return e
		}
		defer rows.Close()
		for rows.Next() {
			var a AccountSummary
			if e = rows.Scan(&a.ID, &a.Login, &a.Enabled, &a.OwnPassword, &a.OriginalPassword, &a.CredentialRevision); e != nil {
				return e
			}
			a.Activated = a.OwnPassword || a.OriginalPassword
			out.Items = append(out.Items, a)
		}
		if e = rows.Err(); e != nil {
			return e
		}
		_ = rows.Close()
		for i := range out.Items {
			a, action := &out.Items[i], ""
			e = tx.QueryRowContext(ctx, "SELECT occurred_at,action FROM ref_audit WHERE actor=? AND action IN (?,?) ORDER BY seq DESC LIMIT 1", a.ID, loginOwn, loginOriginal).Scan(&a.LastLoginAt, &action)
			if e != nil && !errors.Is(e, sql.ErrNoRows) {
				return e
			}
			a.LastLoginOriginal = action == loginOriginal
		}
		return nil
	})
	if e != nil {
		return DirectoryPage[AccountSummary]{}, e
	}
	if len(out.Items) > limit {
		out.Items = out.Items[:limit]
		out.Next = out.Items[limit-1].ID
	}
	return out, nil
}
