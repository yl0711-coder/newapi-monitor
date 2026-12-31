package store

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"time"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
)

const setupActions = ident.Read | ident.Manage | ident.Approve | ident.Grant

// SetupMember binds an approved commissioning action to an existing person.
type SetupMember struct {
	Subject  ident.Subject
	PersonID string
	Actions  ident.Capability
}

// SetupMandate is a private, independently approved operator input, not an
// HTTP DTO or a grant of money, directory visibility, or portal disclosure.
type SetupMandate struct {
	DatabaseID, Environment, RecoveryID          string
	ApprovalRef, ApprovedBy, SiteID, SourceEpoch string
	ValidFrom, ValidUntil                        int64
	MaxCases                                     int
	Members                                      []SetupMember
}

// LoadSetupMandate accepts one explicitly selected private regular file.
func LoadSetupMandate(path string) (SetupMandate, error) {
	var in SetupMandate
	if !filepath.IsAbs(path) {
		return in, ErrInvalid
	}
	f, e := privateFile(path, os.O_RDONLY)
	if e != nil {
		return in, e
	}
	defer f.Close()
	b, e := io.ReadAll(io.LimitReader(f, 65537))
	if e != nil || len(b) > 65536 {
		return in, ErrInvalid
	}
	d := json.NewDecoder(bytes.NewReader(b))
	if e = uniqueBootstrapJSON(d, 0); e != nil {
		return in, ErrInvalid
	}
	if _, e = d.Token(); !errors.Is(e, io.EOF) {
		return in, ErrInvalid
	}
	d = json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if e = d.Decode(&in); e != nil {
		return SetupMandate{}, ErrInvalid
	}
	return in, nil
}

// InstallSetupMandate is offline-only: the caller must take the runtime's
// writer lock through Open. It does not reopen or alter the sealed roster.
func (s *Store) InstallSetupMandate(ctx context.Context, actor, key, reason string, in SetupMandate) (Outcome, error) {
	if in.DatabaseID != s.id.DatabaseID || in.Environment != s.id.Environment || !validID(in.RecoveryID) ||
		!validText(in.ApprovalRef, 160) || !validText(in.ApprovedBy, 160) || !(ident.Subject{SiteID: in.SiteID, SourceEpoch: in.SourceEpoch, UserID: 1}).Valid() ||
		in.ValidFrom <= 0 || in.ValidUntil <= in.ValidFrom || in.MaxCases < 1 || in.MaxCases > 32 || len(in.Members) < 3 || len(in.Members) > 32 {
		return Outcome{}, ErrInvalid
	}
	in.Members = slices.Clone(in.Members)
	slices.SortFunc(in.Members, func(a, b SetupMember) int {
		if a.Subject.UserID < b.Subject.UserID {
			return -1
		}
		if a.Subject.UserID > b.Subject.UserID {
			return 1
		}
		return 0
	})
	persons := map[string]bool{}
	subjects := map[ident.Subject]bool{}
	combined := ident.Read
	for _, m := range in.Members {
		if !m.Subject.Valid() || m.Subject.SiteID != in.SiteID || m.Subject.SourceEpoch != in.SourceEpoch || !validText(m.PersonID, 160) || m.PersonID == in.ApprovedBy || persons[m.PersonID] || subjects[m.Subject] || m.Actions&ident.Read == 0 || m.Actions&^setupActions != 0 {
			return Outcome{}, ErrInvalid
		}
		persons[m.PersonID] = true
		subjects[m.Subject] = true
		combined |= m.Actions
	}
	if combined != setupActions {
		return Outcome{}, ErrInvalid
	}
	b, e := json.Marshal(in)
	if e != nil {
		return Outcome{}, ErrInvalid
	}
	return s.Execute(ctx, Command{actor, "setup.install", key, digest(string(b)), reason}, func(c *sql.Conn) (string, error) {
		r, e := activeRecovery(ctx, c)
		if e != nil {
			return "", e
		}
		if r.Incarnation != in.RecoveryID {
			return "", ErrConflict
		}
		if in.ValidUntil <= s.now().Unix() {
			return "", ErrInvalid
		}
		var n int
		if e = c.QueryRowContext(ctx, "SELECT count(*) FROM ref_setup_mandate WHERE approval_ref=?", in.ApprovalRef).Scan(&n); e != nil {
			return "", e
		}
		if n != 0 {
			return "", ErrConflict
		}
		id, e := newID()
		if e != nil {
			return "", e
		}
		if _, e = c.ExecContext(ctx, `INSERT INTO ref_setup_mandate VALUES(?,?,?,?,?,?,?,?,?,?,'active')`, id, in.ApprovalRef, in.ApprovedBy, in.SiteID, in.SourceEpoch, in.RecoveryID, in.ValidFrom, in.ValidUntil, in.MaxCases, digest(string(b))); e != nil {
			return "", e
		}
		for _, m := range in.Members {
			p, e := staffBySubject(ctx, c, m.Subject)
			if e != nil {
				return "", e
			}
			if p.PersonID != m.PersonID || !p.Enabled || p.Caps&m.Actions != m.Actions || in.ValidFrom < p.ValidFrom || in.ValidUntil > p.ValidUntil {
				return "", ident.ErrForbidden
			}
			if _, e = c.ExecContext(ctx, "INSERT INTO ref_setup_member VALUES(?,?,?,?)", id, p.ID, m.PersonID, int64(m.Actions)); e != nil {
				return "", e
			}
		}
		if _, e = c.ExecContext(ctx, "INSERT INTO ref_setup_seal VALUES(?)", id); e != nil {
			return "", e
		}
		return id, nil
	})
}

type setupMandate struct {
	ID, Site, Epoch, Recovery, State string
	From, Until                      int64
	Max                              int
}

func readSetupMandate(ctx context.Context, q queryer, id string) (setupMandate, error) {
	var m setupMandate
	e := q.QueryRowContext(ctx, "SELECT id,site_id,source_epoch,recovery_id,state,valid_from,valid_until,max_cases FROM ref_setup_mandate WHERE id=? AND EXISTS(SELECT 1 FROM ref_setup_seal WHERE mandate_id=ref_setup_mandate.id)", id).Scan(&m.ID, &m.Site, &m.Epoch, &m.Recovery, &m.State, &m.From, &m.Until, &m.Max)
	if errors.Is(e, sql.ErrNoRows) {
		e = ErrNotFound
	}
	return m, e
}
func checkSetupMember(ctx context.Context, q queryer, row ident.Session, need ident.Capability, id string, now time.Time) (setupMandate, error) {
	m, e := readSetupMandate(ctx, q, id)
	if e != nil {
		return m, e
	}
	r, e := activeRecovery(ctx, q)
	if e != nil {
		return m, e
	}
	if m.State != "active" || m.Recovery != r.Incarnation || row.Subject.SiteID != m.Site || row.Subject.SourceEpoch != m.Epoch || now.Unix() < m.From || now.Unix() >= m.Until {
		return m, ident.ErrForbidden
	}
	var person string
	var actions ident.Capability
	e = q.QueryRowContext(ctx, "SELECT person_id,actions FROM ref_setup_member WHERE mandate_id=? AND staff_id=?", id, row.PrincipalID).Scan(&person, &actions)
	if errors.Is(e, sql.ErrNoRows) {
		return m, ident.ErrForbidden
	}
	if e != nil {
		return m, e
	}
	if person != row.PersonID || actions&need != need {
		return m, ident.ErrForbidden
	}
	return m, nil
}

// AgencySetup is a commissioning use case; it never grants generic scope
// exceptions to StaffAccess, account administration or published data.
type AgencySetup struct {
	s         *Store
	authority ident.Authority
	now       func() time.Time
}

func NewAgencySetup(s *Store, a ident.Authority) (*AgencySetup, error) {
	if s == nil {
		return nil, ErrInvalid
	}
	service, e := ident.New(s, a)
	if e != nil || !service.HasAuthority() {
		return nil, ErrInvalid
	}
	return &AgencySetup{s, a, time.Now}, nil
}
func (a *AgencySetup) check(ctx context.Context, c *sql.Conn, token string, p ident.Proof, need ident.Capability, mandate string) (ident.Session, setupMandate, error) {
	row, e := checkStaffProof(ctx, c, token, p, need, a.now())
	if e != nil {
		return row, setupMandate{}, e
	}
	m, e := checkSetupMember(ctx, c, row, need, mandate, a.now())
	return row, m, e
}
func (a *AgencySetup) RevokeMandate(ctx context.Context, token string, p ident.Proof, key, reason, id string) (Outcome, error) {
	if !validID(id) {
		return Outcome{}, ErrInvalid
	}
	return a.s.executeChecked(ctx, adminCommand(p, "setup.revoke", key, reason, id), false, func(c *sql.Conn) error {
		_, _, e := a.check(ctx, c, token, p, ident.Approve, id)
		return e
	}, func(c *sql.Conn) (string, error) {
		_, e := c.ExecContext(ctx, "UPDATE ref_setup_mandate SET state='revoked' WHERE id=? AND state='active'", id)
		return id, e
	})
}
