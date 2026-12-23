package siteusage

import (
	"context"
	"errors"
	"time"
)

var (
	ErrUnauthenticated      = errors.New("site usage session invalid")
	ErrForbidden            = errors.New("site usage permission denied")
	ErrAuthorityUnavailable = errors.New("site usage authority unavailable")
	ErrAuthorizationChanged = errors.New("site usage authorization changed")
)

// SessionBinding must come from a server-verified session, never uname or a
// request body. Subject is a positive main-site account in an approved epoch.
// Recreating a source or session must not reuse its identity/version.
type SessionBinding struct {
	Subject        AccountRef
	SessionID      string
	SessionVersion int64
}

func (b SessionBinding) valid() bool {
	return b.Subject.RequireKnown() == nil && b.Subject.SiteID == MainSite &&
		validReference(b.SessionID) && b.SessionVersion > 0
}

func validReference(s string) bool {
	if len(s) < 1 || len(s) > 128 {
		return false
	}
	for _, c := range s {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_') {
			return false
		}
	}
	return true
}

// AuthorizationState is one fresh, coherent read from the trusted authority.
// Time comes from that authority, not from the client. Revisions are positive,
// durable, monotone and never reused even after revocation then regrant.
type AuthorizationState struct {
	Binding          SessionBinding
	Scope            Scope
	Now              time.Time
	SessionExpiresAt time.Time
	GrantExpiresAt   time.Time
	SessionActive    bool
	MainAdmin        bool
	MainRevision     int64
	GrantRevision    int64
	GrantActive      bool
	UsageRead        bool
	DirectoryRead    bool
}

// AuthorizationAuthority must resolve the live stable subject, current main
// qualification, session and scoped grant without cached cookie roles. Each
// call is a fresh authority read, not the report's repeatable-read transaction.
// Implementations must bound I/O and persist revisions across restart. No
// production adapter exists yet: absence of one must keep business reads off.
type AuthorizationAuthority interface {
	LoadAuthorization(context.Context, SessionBinding, Scope) (AuthorizationState, error)
}

func (s AuthorizationState) check(binding SessionBinding, scope Scope, directory bool) error {
	if s.Binding != binding || !s.SessionActive || s.Now.IsZero() ||
		s.SessionExpiresAt.IsZero() || !s.Now.Before(s.SessionExpiresAt) {
		return ErrUnauthenticated
	}
	if s.Scope != scope || !s.MainAdmin || s.MainRevision <= 0 ||
		s.GrantRevision <= 0 || !s.GrantActive || !s.UsageRead ||
		s.GrantExpiresAt.IsZero() || !s.Now.Before(s.GrantExpiresAt) ||
		directory && !s.DirectoryRead {
		return ErrForbidden
	}
	return nil
}

// WithAuthorizedRead buffers a result and returns zero on failed final review.
// read must not stream/send a response or perform business writes. It still
// must enforce the separate publication, snapshot and directory-revision
// contracts. This primitive neither opens HTTP routes nor issues sessions.
func WithAuthorizedRead[T any](ctx context.Context, authority AuthorizationAuthority,
	binding SessionBinding, scope Scope, directory bool,
	read func(context.Context) (T, error)) (T, error) {
	var zero T
	if !binding.valid() {
		return zero, ErrUnauthenticated
	}
	if scope.Validate() != nil || scope.SiteID != HongKongSite {
		return zero, ErrForbidden
	}
	if authority == nil || read == nil {
		return zero, ErrAuthorityUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	before, err := loadAuthorization(ctx, authority, binding, scope, directory)
	if err != nil {
		return zero, err
	}
	result, err := read(ctx)
	if err != nil {
		return zero, err
	}
	after, err := loadAuthorization(ctx, authority, binding, scope, directory)
	if err != nil {
		return zero, err
	}
	// An authority clock moving backwards cannot prove continuous validity.
	if after.Now.Before(before.Now) {
		return zero, ErrAuthorityUnavailable
	}
	before.Now = after.Now
	if before != after {
		return zero, ErrAuthorizationChanged
	}
	if err = ctx.Err(); err != nil {
		return zero, ErrAuthorityUnavailable
	}
	return result, nil
}

func loadAuthorization(ctx context.Context, a AuthorizationAuthority, b SessionBinding,
	s Scope, directory bool) (AuthorizationState, error) {
	var zero AuthorizationState
	if ctx.Err() != nil {
		return zero, ErrAuthorityUnavailable
	}
	state, err := a.LoadAuthorization(ctx, b, s)
	if ctx.Err() != nil {
		return zero, ErrAuthorityUnavailable
	}
	if err != nil {
		if errors.Is(err, ErrUnauthenticated) {
			return zero, ErrUnauthenticated
		}
		if errors.Is(err, ErrForbidden) {
			return zero, ErrForbidden
		}
		return zero, ErrAuthorityUnavailable
	}
	if err = state.check(b, s, directory); err != nil {
		return zero, err
	}
	return state, nil
}
