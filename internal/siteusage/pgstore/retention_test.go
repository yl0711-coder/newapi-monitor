package pgstore

import (
	"errors"
	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"testing"
	"time"
)

func TestRetentionContractsRejectUnboundedOrMixedReferences(t *testing.T) {
	scope := su.Scope{SiteID: su.HongKongSite, SourceEpoch: 1}
	w := &Writer{scope: scope}
	build := VersionRef{Scope: scope, Kind: "build", HourStart: 1797728400, Generation: 1}
	dir := VersionRef{Scope: scope, Kind: "directory", Term: 1, Sequence: 1}
	if _, e := w.orderedVersions([]VersionRef{dir, build}); e != nil {
		t.Fatal(e)
	}
	bad := build
	bad.Scope.SiteID = su.MainSite
	for _, refs := range [][]VersionRef{nil, {build, build}, {bad}} {
		if _, e := w.orderedVersions(refs); e == nil {
			t.Fatal("bad refs")
		}
	}
	bad = build
	bad.Term = 1
	if bad.valid() {
		t.Fatal("mixed reference")
	}
	if (GCPolicy{"policy", time.Hour}).valid() {
		t.Fatal("retention shorter than contract")
	}
	if !(GCPolicy{"policy", 24 * time.Hour}).valid() {
		t.Fatal("valid retention")
	}
	for _, kind := range []string{"verify", "restore", "review", "export"} {
		s := HoldSpec{Kind: kind, RefID: "task", OwnerRef: "owner", ReviewAt: time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)}
		if !s.valid() {
			t.Fatal(kind)
		}
		s.ReviewAt = s.ReviewAt.Add(time.Nanosecond)
		if s.valid() {
			t.Fatal("silently rounded review deadline")
		}
	}
}
func TestViewRevisionIgnoresPublicationButRejectsControlChanges(t *testing.T) {
	v := ViewRevision{Scope: su.Scope{SiteID: su.HongKongSite, SourceEpoch: 1}, Control: 1, Visibility: 1, Directory: 1, Global: 1, Recovery: 1}
	fresh := v
	fresh.Visibility++
	if CheckViewRevision(v, fresh, true) != nil {
		t.Fatal("ordinary publication invalidated read")
	}
	fresh.Directory++
	if CheckViewRevision(v, fresh, false) != nil || !errors.Is(CheckViewRevision(v, fresh, true), ErrDirectoryRevoked) {
		t.Fatal("directory dependency")
	}
	fresh = v
	fresh.Recovery++
	if !errors.Is(CheckViewRevision(v, fresh, false), ErrViewRecovered) {
		t.Fatal("recovery")
	}
	fresh = v
	fresh.Global++
	if !errors.Is(CheckViewRevision(v, fresh, false), ErrViewRevoked) {
		t.Fatal("revocation")
	}
	fresh = v
	fresh.BlockedReason = "conflict"
	if !errors.Is(CheckViewRevision(v, fresh, false), ErrViewBlocked) {
		t.Fatal("blocked")
	}
}
