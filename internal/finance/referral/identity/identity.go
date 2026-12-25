// Package identity authorizes independent Finance identities. It neither
// supplies production credentials nor grants business access by itself.
package identity

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"reflect"
	"strings"
	"time"
)

var (
	ErrInvalid              = errors.New("invalid finance identity input")
	ErrUnauthenticated      = errors.New("finance sign-in required")
	ErrForbidden            = errors.New("finance permission denied")
	ErrAuthorityUnavailable = errors.New("finance source authority unavailable")
	ErrBackendUnavailable   = errors.New("finance identity store unavailable")
	ErrBusy                 = errors.New("finance authentication busy")
	ErrCredentialRevoked    = errors.New("finance source session invalid")
)

type Realm string

const (
	Staff Realm = "staff"
	Agent Realm = "agent"
)

type Capability uint64

const (
	Read Capability = 1 << iota
	Manage
	Prepare
	Review
	Approve
	Publish
	Grant
	Export
	Cashier
	PortalRead
)
const StaffAll = Read | Manage | Prepare | Review | Approve | Publish | Grant | Export | Cashier

type Subject struct {
	SiteID, SourceEpoch string
	UserID              int64
}

func validText(s string, max int) bool {
	return len(s) > 0 && len(s) <= max && strings.TrimSpace(s) == s && !strings.ContainsAny(s, "\x00\r\n")
}
func (s Subject) Valid() bool {
	return validText(s.SiteID, 80) && validText(s.SourceEpoch, 80) && s.UserID > 0
}

type Qualification struct {
	Subject     Subject
	Enabled     bool
	Role        int
	AuthVersion int64
}

// Authority must read the approved, current authority, not a replica or cache.
// Source write-path coverage for AuthVersion requires separate live validation.
type Authority interface {
	Qualify(context.Context, Subject) (Qualification, error)
}
type Session struct {
	GrantValidFrom, GrantValidUntil               int64
	IssuedAt                                      time.Time
	IssuedAgencyRevision, AgencyRevision          int64
	ID, PrincipalID, PersonID, AgencyID, ScopeRef string
	Realm                                         Realm
	Subject                                       Subject
	Enabled, AgencyEnabled                        bool
	Capabilities                                  Capability
	IssuedGrantRevision, GrantRevision            int64
	IssuedCredentialRevision, CredentialRevision  int64
	IssuedAuthorityVersion                        int64
	BoundMonitorDigest                            string
	IssuedRecoveryID, RecoveryID, RecoveryState   string
	ExpiresAt                                     time.Time
}

// Lookup must return one current read snapshot, including live grant,
// credential, agency and recovery state. Never return a cached issue-time grant.
// A missing/revoked session is ErrUnauthenticated; other errors fail closed.
type Backend interface {
	Lookup(context.Context, string) (Session, error)
}
type Service struct {
	backend   Backend
	authority Authority
	now       func() time.Time
}

func New(b Backend, a Authority) (*Service, error) {
	if nilInterface(b) {
		return nil, ErrInvalid
	}
	if nilInterface(a) {
		a = nil
	}
	return &Service{b, a, time.Now}, nil
}

// HasAuthority reports configuration only, never a successful qualification.
func (s *Service) HasAuthority() bool { return s != nil && s.authority != nil }
func nilInterface(v any) bool {
	if v == nil {
		return true
	}
	r := reflect.ValueOf(v)
	switch r.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return r.IsNil()
	}
	return false
}
func NewToken() (string, error) {
	b := make([]byte, 32)
	if _, e := rand.Read(b); e != nil {
		return "", e
	}
	return hex.EncodeToString(b), nil
}
func tokenValid(s string) bool {
	b, e := hex.DecodeString(s)
	return e == nil && len(b) == 32 && strings.ToLower(s) == s
}
func Digest(s string) string { h := sha256.Sum256([]byte(s)); return hex.EncodeToString(h[:]) }
func recoveryIDValid(s string) bool {
	b, e := hex.DecodeString(s)
	return e == nil && len(b) == 16 && strings.ToLower(s) == s
}
func validSession(s Session, realm Realm, now time.Time) bool {
	return !s.IssuedAt.IsZero() && !now.Before(s.IssuedAt) && s.ExpiresAt.After(s.IssuedAt) && s.ExpiresAt.Sub(s.IssuedAt) <= 8*time.Hour &&
		s.Realm == realm && validText(s.ID, 160) && validText(s.PrincipalID, 160) && s.Enabled &&
		s.IssuedGrantRevision > 0 && s.IssuedGrantRevision == s.GrantRevision &&
		s.IssuedCredentialRevision > 0 && s.IssuedCredentialRevision == s.CredentialRevision &&
		recoveryIDValid(s.RecoveryID) && s.RecoveryID == s.IssuedRecoveryID && s.RecoveryState == "active" && now.Before(s.ExpiresAt)
}
func (s *Service) lookup(ctx context.Context, token string) (Session, error) {
	if !tokenValid(token) {
		return Session{}, ErrUnauthenticated
	}
	row, e := s.backend.Lookup(ctx, Digest(token))
	if errors.Is(e, ErrUnauthenticated) {
		return Session{}, ErrUnauthenticated
	}
	if e != nil {
		return Session{}, ErrBackendUnavailable
	}
	return row, nil
}

// Proof is process-local and short-lived, not a signed token or reusable
// session. Domain writes must Check it against a fresh snapshot IN their tx.
type Proof struct {
	session               Session
	need                  Capability
	checkedAt, validUntil time.Time
}

func (p Proof) Principal() string { return p.session.PrincipalID }
func (p Proof) Person() string    { return p.session.PersonID }
func (p Proof) Agency() string    { return p.session.AgencyID }
func (p Proof) Realm() Realm      { return p.session.Realm }
func (p Proof) Scope() string     { return p.session.ScopeRef }
func (p Proof) Check(current Session, need Capability, now time.Time) error {
	if p.need == 0 || need != p.need || now.Before(p.checkedAt) || !now.Before(p.validUntil) {
		return ErrForbidden
	}
	if !current.ExpiresAt.Equal(p.session.ExpiresAt) || !current.IssuedAt.Equal(p.session.IssuedAt) {
		return ErrForbidden
	}
	a, b := current, p.session
	a.ExpiresAt = time.Time{}
	b.ExpiresAt = time.Time{}
	a.IssuedAt = time.Time{}
	b.IssuedAt = time.Time{}
	if a != b || !validSession(current, current.Realm, now) {
		return ErrForbidden
	}
	return nil
}

// AuthorizeStaff additionally requires the existing Monitor middleware to
// validate its current cookie. Binding is to the login instance, never a name.
func (s *Service) AuthorizeStaff(ctx context.Context, token, monitorToken string, need Capability) (Proof, error) {
	if need == 0 || need&^StaffAll != 0 {
		return Proof{}, ErrInvalid
	}
	row, e := s.lookup(ctx, token)
	if e != nil {
		return Proof{}, e
	}
	now := s.now()
	if !validSession(row, Staff, now) || !row.Subject.Valid() || !validText(row.PersonID, 160) || !validText(row.ScopeRef, 160) || row.AgencyID != "" ||
		row.GrantValidFrom <= 0 || now.Unix() < row.GrantValidFrom || now.Unix() >= row.GrantValidUntil ||
		!validText(monitorToken, 4096) || row.BoundMonitorDigest != Digest(monitorToken) || row.Capabilities&need != need ||
		row.Capabilities&Read == 0 || row.Capabilities&^StaffAll != 0 || row.IssuedAuthorityVersion < 1 {
		return Proof{}, ErrForbidden
	}
	if s.authority == nil {
		return Proof{}, ErrAuthorityUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	q, e := s.authority.Qualify(ctx, row.Subject)
	if errors.Is(e, ErrUnauthenticated) || errors.Is(e, ErrForbidden) {
		return Proof{}, errors.Join(ErrForbidden, ErrCredentialRevoked)
	}
	if e != nil || ctx.Err() != nil {
		return Proof{}, ErrAuthorityUnavailable
	}
	after := s.now()
	if q.Subject != row.Subject || !q.Enabled || q.AuthVersion != row.IssuedAuthorityVersion || q.AuthVersion < 1 || q.Role < 10 {
		return Proof{}, errors.Join(ErrForbidden, ErrCredentialRevoked)
	}
	if need&^(Read|Export) != 0 && q.Role < 100 {
		return Proof{}, ErrForbidden
	}
	if after.Sub(now) >= time.Second || after.Before(now) || !after.Before(row.ExpiresAt) || after.Unix() >= row.GrantValidUntil {
		return Proof{}, ErrForbidden
	}
	until := now.Add(time.Second)
	if row.ExpiresAt.Before(until) {
		until = row.ExpiresAt
	}
	if time.Unix(row.GrantValidUntil, 0).Before(until) {
		until = time.Unix(row.GrantValidUntil, 0)
	}
	return Proof{row, need, now, until}, nil
}
func (s *Service) AuthorizeAgent(ctx context.Context, token string) (Proof, error) {
	row, e := s.lookup(ctx, token)
	if e != nil {
		return Proof{}, e
	}
	now := s.now()
	if !validSession(row, Agent, now) || !row.AgencyEnabled || row.IssuedAgencyRevision < 1 || row.IssuedAgencyRevision != row.AgencyRevision || !validText(row.AgencyID, 160) || row.PersonID != "" ||
		row.GrantValidFrom != 0 || row.GrantValidUntil != 0 ||
		row.Subject != (Subject{}) || row.ScopeRef != "" || row.BoundMonitorDigest != "" || row.Capabilities != PortalRead {
		return Proof{}, ErrForbidden
	}
	until := now.Add(time.Second)
	if row.ExpiresAt.Before(until) {
		until = row.ExpiresAt
	}
	return Proof{row, PortalRead, now, until}, nil
}
