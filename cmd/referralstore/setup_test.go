package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
)

func TestOfflineSetupMandateBoundToDatabaseAndSealedRoster(t *testing.T) {
	ctx := t.Context()
	o := store.Options{Directory: filepath.Join(t.TempDir(), "referral"), Environment: "synthetic"}
	id, e := store.Initialize(ctx, o)
	if e != nil {
		t.Fatal(e)
	}
	o.DatabaseID = id.DatabaseID
	s, e := store.Open(ctx, o)
	if e != nil {
		t.Fatal(e)
	}
	now := time.Now().Unix()
	caps := ident.Read | ident.Manage | ident.Approve | ident.Grant
	entries := []store.StaffBootstrapEntry{}
	members := []store.SetupMember{}
	for i := 0; i < 3; i++ {
		subject := ident.Subject{SiteID: "main", SourceEpoch: "e1", UserID: int64(101 + i)}
		person := "person-" + strconv.Itoa(i)
		entries = append(entries, store.StaffBootstrapEntry{Subject: subject, PersonID: person, Capabilities: caps, ValidFrom: now - 60, ValidUntil: now + 7200})
		members = append(members, store.SetupMember{Subject: subject, PersonID: person, Actions: caps})
	}
	if _, e = s.BootstrapStaff(ctx, "operator", "roster", "approved roster", store.StaffBootstrap{ApprovalRef: "roster-proof", ApprovedBy: "independent-owner", Entries: entries}); e != nil {
		t.Fatal(e)
	}
	r, e := s.Recovery(ctx)
	if e != nil {
		t.Fatal(e)
	}
	if e = s.Close(); e != nil {
		t.Fatal(e)
	}
	m := store.SetupMandate{DatabaseID: id.DatabaseID, Environment: "synthetic", RecoveryID: r.Incarnation, ApprovalRef: "limited-commissioning", ApprovedBy: "independent-owner", SiteID: "main", SourceEpoch: "e1", ValidFrom: now - 1, ValidUntil: now + 3600, MaxCases: 3, Members: members}
	b, e := json.Marshal(m)
	if e != nil {
		t.Fatal(e)
	}
	manifest := filepath.Join(t.TempDir(), "mandate.json")
	if e = os.WriteFile(manifest, b, 0600); e != nil {
		t.Fatal(e)
	}
	args := []string{"-directory", o.Directory, "-environment", "synthetic", "-database-id", o.DatabaseID, "-install-setup-mandate", "-manifest", manifest, "-actor", "operator", "-operation-key", "install-once", "-reason", "approved bounded mandate"}
	var out bytes.Buffer
	if e = run(ctx, args, &out); e != nil {
		t.Fatal(e)
	}
	var first store.Outcome
	if e = json.Unmarshal(out.Bytes(), &first); e != nil {
		t.Fatal(e)
	}
	out.Reset()
	if e = run(ctx, args, &out); e != nil {
		t.Fatal(e)
	}
	var replay store.Outcome
	if e = json.Unmarshal(out.Bytes(), &replay); e != nil || !replay.Replayed || replay.Resource != first.Resource {
		t.Fatal(replay, e)
	}
	for _, bad := range []string{`{"ApprovalRef":"a","ApprovalRef":"b"}`, `{"ApprovalRef":"a","approvalref":"b"}`, `{"ApprovalRef":"a","Unknown":true}`, `{} {}`, strings.Repeat(" ", 65537)} {
		if e = os.WriteFile(manifest, []byte(bad), 0600); e != nil {
			t.Fatal(e)
		}
		if _, e = store.LoadSetupMandate(manifest); e == nil {
			t.Fatal("ambiguous manifest accepted")
		}
	}
	if e = os.WriteFile(manifest, b, 0600); e != nil {
		t.Fatal(e)
	}
	if e = os.Chmod(manifest, 0644); e != nil {
		t.Fatal(e)
	}
	if _, e = store.LoadSetupMandate(manifest); e == nil {
		t.Fatal("public manifest accepted")
	}
	if e = os.Chmod(manifest, 0600); e != nil {
		t.Fatal(e)
	}
	link := filepath.Join(t.TempDir(), "symlink.json")
	if e = os.Symlink(manifest, link); e != nil {
		t.Fatal(e)
	}
	if _, e = store.LoadSetupMandate(link); e == nil {
		t.Fatal("symlink accepted")
	}
	m.DatabaseID = strings.Repeat("f", 32)
	bad, e := json.Marshal(m)
	if e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(manifest, bad, 0600); e != nil {
		t.Fatal(e)
	}
	if e = run(ctx, args, &out); e == nil {
		t.Fatal("cross-database mandate accepted")
	}
}
