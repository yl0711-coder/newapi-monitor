package siteusage

import (
	"errors"
	"testing"
)

func TestMainSourceRevisionContinuity(t *testing.T) {
	subject := AccountRef{Scope: Scope{MainSite, 1}, UserID: 7}
	b := MainCredential{subject, 1}
	for _, tc := range []struct {
		name     string
		revision int64
		role     int
		enabled  bool
		epoch    int64
		want     error
	}{
		{"unchanged", 1, 10, true, 1, nil},
		{"nameOnly", 1, 10, true, 1, nil},
		{"demoted", 2, 1, true, 1, ErrUnauthenticated},
		{"restoredBetweenReads", 3, 10, true, 1, ErrUnauthenticated},
		{"disabled", 2, 10, false, 1, ErrUnauthenticated},
		{"enabledAgain", 3, 10, true, 1, ErrUnauthenticated},
		{"missingVersion", 0, 10, true, 1, ErrAuthorityUnavailable},
		{"sourceRecreated", 1, 10, true, 2, ErrAuthorityUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := MainQualification{subject, tc.revision, tc.role, tc.enabled}
			q.Subject.SourceEpoch = tc.epoch
			if e := CheckMainQualification(b, q, 10); !errors.Is(e, tc.want) {
				t.Fatal(e)
			}
		})
	}
	t.Run("positiveVersionWentBack", func(t *testing.T) {
		old := MainCredential{subject, 7}
		current := MainQualification{subject, 6, 10, true}
		if e := CheckMainQualification(old, current, 10); !errors.Is(e, ErrUnauthenticated) {
			t.Fatal(e)
		}
	})
	if e := CheckMainQualification(b, MainQualification{subject, 1, 10, true}, 100); !errors.Is(e, ErrForbidden) {
		t.Fatal(e)
	}
	if e := CheckMainQualification(MainCredential{subject, 3}, MainQualification{subject, 3, 10, true}, 10); e != nil {
		t.Fatal(e)
	}
}
