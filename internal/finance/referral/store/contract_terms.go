package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"sync"
	"time"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/terms"
)

// ContractTerms owns dated contracts, not calculations or portal publication.
// This batch enables synthetic defaults only. A real signed-policy registry and
// organization-history acceptance must precede real/override write ports.
type ContractTerms struct {
	s           *Store
	authority   ident.Authority
	site, epoch string
	now         func() time.Time

	openMu sync.Mutex
	open   map[string]*openMonth
}

func NewContractTerms(s *Store, a ident.Authority, site, epoch string) (*ContractTerms, error) {
	if s == nil || !(ident.Subject{SiteID: site, SourceEpoch: epoch, UserID: 1}).Valid() {
		return nil, ErrInvalid
	}
	auth, e := ident.New(s, a)
	if e != nil || !auth.HasAuthority() {
		return nil, ErrInvalid
	}
	return &ContractTerms{s: s, authority: a, site: site, epoch: epoch, now: time.Now}, nil
}
func (a *ContractTerms) check(ctx context.Context, q queryer, token string, p ident.Proof, need ident.Capability, agency string, write bool) (ident.Session, error) {
	row, e := directorySession(ctx, q, token, p, need)
	if e != nil {
		return row, e
	}
	if row.Subject.SiteID != a.site || row.Subject.SourceEpoch != a.epoch {
		return row, ident.ErrForbidden
	}
	if e = containsAgencies(ctx, q, row.ScopeRef, []string{agency}); e != nil {
		return row, e
	}
	var enabled bool
	if e = q.QueryRowContext(ctx, "SELECT enabled FROM ref_agency WHERE id=?", agency).Scan(&enabled); errors.Is(e, sql.ErrNoRows) {
		return row, ErrNotFound
	}
	if e != nil {
		return row, e
	}
	if write && !enabled {
		return row, ident.ErrForbidden
	}
	if write {
		if _, err := a.businessSource(ctx, q); err != nil {
			return row, err
		}
	}
	return row, nil
}

type DefaultProposal struct {
	Key, Reason, AgencyID, EvidenceRef string
	ExpectedRevision                   int64
	Intervals                          []terms.Interval
}
type TermRevision struct {
	ID, ScopeID, AgencyID, Actor, PersonID, EvidenceRef, Reason, Digest string
	Revision, BaseRevision, RecordedAt                                  int64
	PreviousID                                                          string
	Intervals                                                           []terms.Interval
	Approval                                                            *TermApproval
	Kind                                                                terms.Kind
	OrganizationID                                                      string
	UserID                                                              int64
	DirectoryVersions                                                   map[string]string
}
type TermApproval struct {
	ApproverID, PersonID, RecoveryID, EvidenceRef, State string
	Grant, Credential, AuthorityVersion                  int64
}

func scanTermRevision(row interface{ Scan(...any) error }) (TermRevision, error) {
	var r TermRevision
	e := row.Scan(&r.ID, &r.ScopeID, &r.AgencyID, &r.Actor, &r.PersonID, &r.EvidenceRef, &r.Reason, &r.Digest, &r.Revision, &r.BaseRevision, &r.RecordedAt, &r.PreviousID, &r.Kind, &r.OrganizationID, &r.UserID)
	if errors.Is(e, sql.ErrNoRows) {
		e = ErrNotFound
	}
	return r, e
}

const termSelect = `SELECT r.id,r.scope_id,COALESCE(k.agency_id,''),r.actor,r.person_id,r.evidence_ref,r.reason,r.payload_digest,r.revision,r.base_revision,r.recorded_at,COALESCE(r.previous_id,''),k.kind,COALESCE(k.org_id,''),k.user_id FROM ref_timeline_rev r JOIN ref_timeline_key k ON k.id=r.scope_id WHERE k.site_id=? AND k.source_epoch=? AND r.sealed=1`

func (a *ContractTerms) readRevision(ctx context.Context, q queryer, id string) (TermRevision, error) {
	r, e := scanTermRevision(q.QueryRowContext(ctx, termSelect+" AND r.id=?", a.site, a.epoch, id))
	if e != nil {
		return r, e
	}
	r.DirectoryVersions, e = loadDirectoryRefs(ctx, q, id)
	return r, e
}
func termHead(ctx context.Context, q queryer, scope string) (id string, revision int64, e error) {
	e = q.QueryRowContext(ctx, `SELECT r.id,r.revision FROM ref_timeline_head h JOIN ref_timeline_rev r ON r.scope_id=h.scope_id AND r.id=h.revision_id WHERE h.scope_id=?`, scope).Scan(&id, &revision)
	if errors.Is(e, sql.ErrNoRows) {
		e = nil
	}
	return
}
func readTermApproval(ctx context.Context, q queryer, id string) (TermApproval, error) {
	var r TermApproval
	e := q.QueryRowContext(ctx, `SELECT approver_id,person_id,recovery_id,evidence_ref,state,grant_revision,credential_revision,authority_version FROM ref_timeline_approval WHERE revision_id=?`, id).Scan(&r.ApproverID, &r.PersonID, &r.RecoveryID, &r.EvidenceRef, &r.State, &r.Grant, &r.Credential, &r.AuthorityVersion)
	if errors.Is(e, sql.ErrNoRows) {
		e = ErrNotFound
	}
	return r, e
}
func (a *ContractTerms) ProposeDefault(ctx context.Context, token string, p ident.Proof, in DefaultProposal) (Outcome, error) {
	if !validID(in.AgencyID) || !validText(in.EvidenceRef, 160) || in.ExpectedRevision < 0 || in.ExpectedRevision == math.MaxInt64 {
		return Outcome{}, ErrInvalid
	}
	normalized, e := terms.Normalize(terms.Default, in.Intervals)
	if e != nil {
		return Outcome{}, ErrInvalid
	}
	in.Intervals = normalized
	return a.s.executeChecked(ctx, adminCommand(p, "terms.propose-default", in.Key, in.Reason, in), false, func(c *sql.Conn) error { _, e := a.check(ctx, c, token, p, ident.Manage, in.AgencyID, true); return e }, func(c *sql.Conn) (string, error) {
		var scope string
		e := c.QueryRowContext(ctx, `SELECT id FROM ref_timeline_key WHERE kind='default' AND site_id=? AND source_epoch=? AND agency_id=?`, a.site, a.epoch, in.AgencyID).Scan(&scope)
		if errors.Is(e, sql.ErrNoRows) {
			scope, e = newID()
			if e != nil {
				return "", e
			}
			_, e = c.ExecContext(ctx, `INSERT INTO ref_timeline_key VALUES(?,'default',?,?,0,NULL,?)`, scope, a.site, a.epoch, in.AgencyID)
		}
		if e != nil {
			return "", e
		}
		previous, head, e := termHead(ctx, c, scope)
		if e != nil {
			return "", e
		}
		if head != in.ExpectedRevision {
			return "", ErrConflict
		}
		var latest int64
		if e = c.QueryRowContext(ctx, "SELECT COALESCE(MAX(revision),0) FROM ref_timeline_rev WHERE scope_id=?", scope).Scan(&latest); e != nil {
			return "", e
		}
		if latest == math.MaxInt64 {
			return "", ErrConflict
		}
		id, e := newID()
		if e != nil {
			return "", e
		}
		b, e := json.Marshal(normalized)
		if e != nil {
			return "", e
		}
		var prev any
		if previous != "" {
			prev = previous
		}
		_, e = c.ExecContext(ctx, `INSERT INTO ref_timeline_rev VALUES(?,?,'default',?,?,?,?,?,?,?,?,?,?,?,0)`, id, scope, a.site, a.epoch, latest+1, head, prev, p.Principal(), p.Person(), in.EvidenceRef, in.Reason, a.now().Unix(), digest(string(b)))
		if e != nil {
			return "", e
		}
		for _, i := range normalized {
			if _, e = c.ExecContext(ctx, `INSERT INTO ref_timeline_interval VALUES(?,'default',?,?,?,?,NULL,NULL,?,?,?,?)`, id, a.site, a.epoch, i.From, i.Until, string(i.Method), i.RateBPS, i.PolicyRef, i.AgreementRef); e != nil {
				return "", e
			}
		}
		if _, e = c.ExecContext(ctx, "UPDATE ref_timeline_rev SET sealed=1 WHERE id=?", id); e != nil {
			return "", e
		}
		return id, nil
	})
}

type TermDecision struct{ Key, Reason, RevisionID, EvidenceRef string }

func (a *ContractTerms) Approve(ctx context.Context, token string, p ident.Proof, in TermDecision) (Outcome, error) {
	if !validID(in.RevisionID) || !validText(in.EvidenceRef, 160) {
		return Outcome{}, ErrInvalid
	}
	return a.s.executeChecked(ctx, adminCommand(p, "terms.approve", in.Key, in.Reason, in), false, func(c *sql.Conn) error {
		r, e := a.readRevision(ctx, c, in.RevisionID)
		if e != nil {
			return e
		}
		row, e := a.checkRevision(ctx, c, token, p, ident.Approve, r, true)
		if e != nil {
			return e
		}
		if row.PersonID == r.PersonID {
			return ident.ErrForbidden
		}
		return nil
	}, func(c *sql.Conn) (string, error) {
		r, e := a.readRevision(ctx, c, in.RevisionID)
		if e != nil {
			return "", e
		}
		_, head, e := termHead(ctx, c, r.ScopeID)
		if e != nil {
			return "", e
		}
		if head != r.BaseRevision {
			return "", ErrConflict
		}
		if e = a.checkOrgRefs(ctx, c, r.DirectoryVersions); e != nil {
			return "", e
		}
		_, e = readTermApproval(ctx, c, r.ID)
		if e == nil {
			return "", ErrConflict
		}
		if !errors.Is(e, ErrNotFound) {
			return "", e
		}
		recovery, e := activeRecovery(ctx, c)
		if e != nil {
			return "", e
		}
		row, e := ReadIdentitySession(ctx, c, ident.Digest(token))
		if e != nil {
			return "", e
		}
		_, e = c.ExecContext(ctx, `INSERT INTO ref_timeline_approval VALUES(?,?,?,?,?,?,?,?, 'approved')`, r.ID, row.PrincipalID, row.PersonID, row.GrantRevision, row.CredentialRevision, row.IssuedAuthorityVersion, recovery.Incarnation, in.EvidenceRef)
		return r.ID, e
	})
}

// Activate never publishes money. External qualification precedes the writer;
// all local qualifications, exact head and immutable decision are rechecked.
func (a *ContractTerms) Activate(ctx context.Context, token string, p ident.Proof, key, reason, id string) (Outcome, error) {
	if !validID(id) {
		return Outcome{}, ErrInvalid
	}
	cmd := adminCommand(p, "terms.activate", key, reason, id)
	if !cmd.valid() {
		return Outcome{}, ErrInvalid
	}
	r, app, replay, e := a.readActivation(ctx, token, p, cmd, id)
	if e != nil {
		return Outcome{}, e
	}
	if replay != nil {
		return *replay, nil
	}
	if app.State != "approved" {
		return Outcome{}, ErrConflict
	}
	var st staffState
	e = a.s.Read(ctx, func(tx *sql.Tx) error { var e error; st, e = readStaff(ctx, tx, app.ApproverID); return e })
	if e != nil {
		return Outcome{}, e
	}
	deadline, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	checked := a.now()
	qualified, e := a.authority.Qualify(deadline, st.Subject)
	if errors.Is(e, ident.ErrForbidden) || errors.Is(e, ident.ErrUnauthenticated) {
		return Outcome{}, ident.ErrForbidden
	}
	if e != nil || deadline.Err() != nil {
		return Outcome{}, ident.ErrAuthorityUnavailable
	}
	if qualified.Subject != st.Subject || !qualified.Enabled || qualified.Role < 100 || qualified.AuthVersion != app.AuthorityVersion {
		return Outcome{}, ident.ErrForbidden
	}
	return a.s.executeChecked(ctx, cmd, false, func(c *sql.Conn) error { _, e := a.checkRevision(ctx, c, token, p, ident.Manage, r, true); return e }, func(c *sql.Conn) (string, error) {
		current, e := readTermApproval(ctx, c, id)
		if e != nil {
			return "", e
		}
		if current != app || current.State != "approved" {
			return "", ErrConflict
		}
		now := a.now()
		person, e := readStaff(ctx, c, app.ApproverID)
		if e != nil {
			return "", e
		}
		recovery, e := activeRecovery(ctx, c)
		if e != nil {
			return "", e
		}
		if now.Before(checked) || now.Sub(checked) >= time.Second || person != st || !person.Enabled || person.PersonID != app.PersonID || person.PersonID == r.PersonID || person.Grant != app.Grant || person.Credential != app.Credential || person.Caps&ident.Approve == 0 || now.Unix() < person.ValidFrom || now.Unix() >= person.ValidUntil || recovery.Incarnation != app.RecoveryID {
			return "", ident.ErrForbidden
		}
		// The independently qualified approver must still cover this exact
		// typed revision, not just its optional agency field.
		if e = a.revisionScope(ctx, c, person.Scope, r); e != nil {
			return "", e
		}
		if e = a.checkOrgRefs(ctx, c, r.DirectoryVersions); e != nil {
			return "", e
		}
		previous, head, e := termHead(ctx, c, r.ScopeID)
		if e != nil {
			return "", e
		}
		if head != r.BaseRevision || previous != r.PreviousID {
			return "", ErrConflict
		}
		if _, e = c.ExecContext(ctx, "UPDATE ref_timeline_approval SET state='used' WHERE revision_id=?", id); e != nil {
			return "", e
		}
		if r.Kind == terms.Assignment {
			intervals, e := loadIntervals(ctx, c, r.ID)
			if e != nil {
				return "", e
			}
			for _, i := range intervals {
				if i.AgencyID != "" {
					if _, e = c.ExecContext(ctx, "INSERT INTO ref_org_context VALUES(?,?,?,?,?,NULL,?) ON CONFLICT DO NOTHING", r.OrganizationID, a.site, a.epoch, i.AgencyID, r.EvidenceRef, r.ID); e != nil {
						return "", e
					}
				}
			}
		}
		if head == 0 {
			_, e = c.ExecContext(ctx, "INSERT INTO ref_timeline_head VALUES(?,?)", r.ScopeID, id)
		} else {
			var result sql.Result
			result, e = c.ExecContext(ctx, "UPDATE ref_timeline_head SET revision_id=? WHERE scope_id=? AND revision_id=?", id, r.ScopeID, previous)
			if e == nil {
				n, err := result.RowsAffected()
				if err != nil {
					return "", err
				}
				if n != 1 {
					return "", ErrConflict
				}
			}
		}
		return id, e
	})
}

// readActivation authorizes the caller, then finds the approval or a replay.
func (a *ContractTerms) readActivation(ctx context.Context, token string, p ident.Proof, cmd Command, id string) (TermRevision, TermApproval, *Outcome, error) {
	var r TermRevision
	var app TermApproval
	var replay *Outcome
	e := a.s.Read(ctx, func(tx *sql.Tx) error {
		var e error
		r, e = a.readRevision(ctx, tx, id)
		if e != nil {
			return e
		}
		if _, e = a.checkRevision(ctx, tx, token, p, ident.Manage, r, true); e != nil {
			return e
		}
		var d, ref string
		e = tx.QueryRowContext(ctx, "SELECT request_digest,result_ref FROM ref_dedup WHERE actor=? AND action=? AND key=?", cmd.Actor, cmd.Action, cmd.Key).Scan(&d, &ref)
		if e == nil {
			if d != cmd.fingerprint() {
				return ErrConflict
			}
			out := Outcome{ref, true}
			replay = &out
			return nil
		}
		if !errors.Is(e, sql.ErrNoRows) {
			return e
		}
		app, e = readTermApproval(ctx, tx, id)
		return e
	})
	return r, app, replay, e
}
func (a *ContractTerms) RevokeApproval(ctx context.Context, token string, p ident.Proof, key, reason, id string) (Outcome, error) {
	if !validID(id) {
		return Outcome{}, ErrInvalid
	}
	return a.s.executeChecked(ctx, adminCommand(p, "terms.revoke-approval", key, reason, id), false, func(c *sql.Conn) error {
		r, e := a.readRevision(ctx, c, id)
		if e != nil {
			return e
		}
		_, e = a.checkRevision(ctx, c, token, p, ident.Approve, r, true)
		return e
	}, func(c *sql.Conn) (string, error) {
		app, e := readTermApproval(ctx, c, id)
		if e != nil {
			return "", e
		}
		if app.State != "approved" {
			return "", ErrConflict
		}
		_, e = c.ExecContext(ctx, "UPDATE ref_timeline_approval SET state='revoked' WHERE revision_id=?", id)
		return id, e
	})
}
