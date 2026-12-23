package siteusage

// MainCredential records the source authority revision at login. It must be
// persisted with the session; a local principal revision is not a substitute.
// This contract is not yet wired into Monitor cookies or ledgerAuthority.
type MainCredential struct {
	Subject        AccountRef
	SourceRevision int64
}
type MainQualification struct {
	Subject        AccountRef
	SourceRevision int64
	Role           int
	Enabled        bool
}

// CheckMainQualification is fail-closed when no reliable source revision exists.
// Source epoch/restore discipline is a prerequisite; a restored/reused source
// must never be admitted under an old epoch.
func CheckMainQualification(b MainCredential, current MainQualification, minRole int) error {
	if b.Subject.RequireKnown() != nil || b.Subject.SiteID != MainSite || b.SourceRevision <= 0 {
		return ErrUnauthenticated
	}
	if minRole != 10 && minRole != 100 {
		return ErrAuthorityUnavailable
	}
	if current.Subject != b.Subject || current.SourceRevision <= 0 {
		return ErrAuthorityUnavailable
	}
	if current.SourceRevision != b.SourceRevision || !current.Enabled {
		return ErrUnauthenticated
	}
	if current.Role < minRole {
		return ErrForbidden
	}
	return nil
}
