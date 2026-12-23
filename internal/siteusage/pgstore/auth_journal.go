package pgstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"math"
	"time"
)

var ErrAuthCommandMismatch = errors.New("authorization command ID reused with different parameters")
var ErrAuthReceiptMissing = errors.New("authorization receipt not found; no retry decision implied")

type PrincipalMutation struct {
	Expected int64
	Active   bool
}
type GrantMutation struct {
	PrincipalVersion, Expected int64
	Grant                      AuthGrant
}
type SessionIssue struct {
	PrincipalVersion int64
	SessionID        string
	TTL              time.Duration
	Credential       su.MainCredential
}

// Exactly one operation, a server-established subject and an approved reference.
// Actor comes from the DB session, never a request field.
type AuthMutation struct {
	ID          string
	Subject     su.AccountRef
	ApprovalRef string
	Principal   *PrincipalMutation
	Grant       *GrantMutation
	Issue       *SessionIssue
	Revoke      *su.SessionBinding
}
type AuthReceipt struct {
	ID          string
	ApprovalRef string
	Operation   string
	Subject     su.AccountRef
	Revision    int64
	Session     *su.SessionBinding
	Replay      bool
}

func (c AuthMutation) describe() (AuthReceipt, [32]byte, error) {
	var zero AuthReceipt
	var empty [32]byte
	if !authReference.MatchString(c.ID) || !mainSubject(c.Subject) || !approval(c.ApprovalRef) {
		return zero, empty, ErrAuthCommand
	}
	n := 0
	r := AuthReceipt{ID: c.ID, Subject: c.Subject, ApprovalRef: c.ApprovalRef}
	validVersion := func(v int64) bool { return v >= 0 && v < math.MaxInt64 }
	if v := c.Principal; v != nil {
		n++
		r.Operation = "principal"
		r.Revision = v.Expected + 1
		if !validVersion(v.Expected) {
			return zero, empty, ErrAuthCommand
		}
	}
	if v := c.Grant; v != nil {
		n++
		r.Operation = "grant"
		r.Revision = v.Expected + 1
		g := v.Grant
		if v.PrincipalVersion <= 0 || !validVersion(v.Expected) || g.Scope.Validate() != nil || g.Scope.SiteID != su.HongKongSite || g.DirectoryRead && !g.UsageRead || g.TTL < time.Second || g.TTL > 365*24*time.Hour || g.TTL%time.Second != 0 || g.ApprovalRef != c.ApprovalRef {
			return zero, empty, ErrAuthCommand
		}
	}
	if v := c.Issue; v != nil {
		n++
		r.Operation = "issue"
		r.Revision = 1
		if v.PrincipalVersion <= 0 || !authReference.MatchString(v.SessionID) || v.TTL < time.Second || v.TTL > 12*time.Hour || v.TTL%time.Second != 0 || v.Credential.Subject != c.Subject || v.Credential.SourceRevision <= 0 {
			return zero, empty, ErrAuthCommand
		}
		r.Session = &su.SessionBinding{Subject: c.Subject, SessionID: v.SessionID, SessionVersion: 1}
	}
	if v := c.Revoke; v != nil {
		n++
		r.Operation = "revoke"
		r.Revision = v.SessionVersion + 1
		if v.Subject != c.Subject || !authReference.MatchString(v.SessionID) || v.SessionVersion <= 0 || !validVersion(v.SessionVersion) {
			return zero, empty, ErrAuthCommand
		}
	}
	if n != 1 {
		return zero, empty, ErrAuthCommand
	}
	b, e := json.Marshal(c)
	if e != nil {
		return zero, empty, ErrAuthCommand
	}
	return r, sha256.Sum256(b), nil
}

// ExecuteAuth commits the reservation/receipt, actual change and trigger audit
// together. A reservation is never externally visible before successful commit.
// Same actor+ID+digest replay returns the original receipt without refreshing
// expiry or reapplying a mutation. DB capability checks precede receipt access.
func (a AuthMaintenance) ExecuteAuth(ctx context.Context, c AuthMutation) (AuthReceipt, error) {
	var zero AuthReceipt
	r, digest, e := c.describe()
	if e != nil {
		return zero, e
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	// All primary-source calls finish before acquiring the schema/subject locks.
	if v := c.Issue; v != nil {
		m, ok := a.Main.(VersionedMainIdentity)
		if !ok {
			return zero, su.ErrAuthorityUnavailable
		}
		q, e := m.ReadMainQualification(ctx, c.Subject)
		if e != nil {
			return zero, qualificationError(e)
		}
		if e = su.CheckMainQualification(v.Credential, q, 10); e != nil {
			return zero, e
		}
	} else if c.Principal != nil && c.Principal.Active || c.Grant != nil && c.Grant.Grant.Active {
		if e = a.requireMain(ctx, c.Subject); e != nil {
			return zero, e
		}
	}
	payload, e := json.Marshal(r)
	if e != nil {
		return zero, ErrAuthCommand
	}
	e = authCommand(ctx, a.DB, func(ctx context.Context, tx *sql.Tx) error {
		// The receipt itself serializes same-ID contenders. Different commands use
		// existing principal->session lock order; a failed operation rolls it back.
		res, e := tx.ExecContext(ctx, `INSERT INTO site_usage.auth_command_receipts(command_id,body_digest,operation,result)
 VALUES($1,$2,$3,$4::jsonb) ON CONFLICT DO NOTHING`, c.ID, digest[:], r.Operation, string(payload))
		if e != nil {
			return e
		}
		count, e := res.RowsAffected()
		if e != nil {
			return e
		}
		if count == 0 {
			prior, e := readAuthReceipt(ctx, tx, c.ID, digest)
			if e != nil {
				return e
			}
			r = prior
			r.Replay = true
			return nil
		}
		switch {
		case c.Principal != nil:
			v := c.Principal
			return setPrincipalTx(ctx, tx, c.Subject, v.Expected, v.Active, c.ApprovalRef)
		case c.Grant != nil:
			v := c.Grant
			return setGrantTx(ctx, tx, c.Subject, v.PrincipalVersion, v.Expected, v.Grant)
		case c.Issue != nil:
			v := c.Issue
			return createSessionTx(ctx, tx, c.Subject, v.PrincipalVersion, v.SessionID, v.TTL, &v.Credential)
		default:
			return revokeSessionTx(ctx, tx, *c.Revoke)
		}
	})
	if e != nil {
		return zero, e
	}
	return r, nil
}

type authReceiptQuery interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func readAuthReceipt(ctx context.Context, q authReceiptQuery, id string, digest [32]byte) (AuthReceipt, error) {
	var r AuthReceipt
	var prior, body []byte
	var op string
	e := q.QueryRowContext(ctx, `SELECT body_digest,operation,result FROM site_usage.auth_command_receipts
 WHERE actor=session_user AND command_id=$1`, id).Scan(&prior, &op, &body)
	if errors.Is(e, sql.ErrNoRows) {
		return r, ErrAuthReceiptMissing
	}
	if e != nil {
		return r, e
	}
	if !bytes.Equal(prior, digest[:]) {
		return r, ErrAuthCommandMismatch
	}
	if json.Unmarshal(body, &r) != nil || r.ID != id || r.Operation != op || !mainSubject(r.Subject) || r.Revision <= 0 || r.Replay {
		return AuthReceipt{}, ErrAuthCommand
	}
	return r, nil
}

// ReconcileAuth is a fresh, bounded, read-only query by the same DB actor.
// Missing is not proof of rollback while an earlier transaction could remain
// unresolved: callers must settle that connection/transaction before retry.
func (a AuthMaintenance) ReconcileAuth(ctx context.Context, c AuthMutation) (AuthReceipt, error) {
	var zero AuthReceipt
	_, digest, e := c.describe()
	if e != nil || a.DB == nil {
		return zero, ErrAuthCommand
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	tx, e := a.DB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelReadCommitted})
	if e != nil {
		return zero, e
	}
	defer func() { _ = tx.Rollback() }()
	if e = prepareAuthCommand(ctx, tx); e != nil {
		return zero, e
	}
	r, e := readAuthReceipt(ctx, tx, c.ID, digest)
	if e != nil {
		return zero, e
	}
	if e = tx.Commit(); e != nil {
		return zero, ErrAuthCommitUnknown
	}
	return r, nil
}
