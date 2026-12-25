package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
)

func TestOfflineStaffBootstrapCLIAndPrivateManifest(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "referral")
	base := []string{"-directory", dir, "-environment", "synthetic"}
	var out bytes.Buffer
	if e := run(t.Context(), append(slicesCopy(base), "-initialize"), &out); e != nil {
		t.Fatal(e)
	}
	var id store.Identity
	if e := json.Unmarshal(out.Bytes(), &id); e != nil {
		t.Fatal(e)
	}
	now := time.Now().Unix()
	m := store.StaffBootstrap{ApprovalRef: "approved-roster", ApprovedBy: "independent-owner", Entries: []store.StaffBootstrapEntry{
		{Subject: ident.Subject{SiteID: "main", SourceEpoch: "e1", UserID: 101}, PersonID: "staff-one", Capabilities: ident.Read | ident.Grant, ValidFrom: now - 1, ValidUntil: now + 3600},
	}}
	b, e := json.Marshal(m)
	if e != nil {
		t.Fatal(e)
	}
	manifest := filepath.Join(t.TempDir(), "approved-roster.json")
	if e = os.WriteFile(manifest, b, 0600); e != nil {
		t.Fatal(e)
	}
	args := append(slicesCopy(base), "-database-id", id.DatabaseID, "-bootstrap-staff", "-manifest", manifest, "-actor", "offline-operator", "-operation-key", "bootstrap-once", "-reason", "approved first roster")
	out.Reset()
	if e = run(t.Context(), args, &out); e != nil {
		t.Fatal(e)
	}
	var first store.Outcome
	if e = json.Unmarshal(out.Bytes(), &first); e != nil {
		t.Fatal(e)
	}
	out.Reset()
	if e = run(t.Context(), args, &out); e != nil {
		t.Fatal(e)
	}
	var second store.Outcome
	if e = json.Unmarshal(out.Bytes(), &second); e != nil || !second.Replayed || first.Resource != second.Resource {
		t.Fatal("bootstrap replay", e)
	}
	for _, bad := range []string{
		`{"ApprovalRef":"a","ApprovalRef":"b","Entries":[]}`,
		`{"ApprovalRef":"a","approvalref":"b","Entries":[]}`,
		`{"ApprovalRef":"a","Unexpected":true}`,
		`{} {}`,
		strings.Repeat(" ", 65537),
	} {
		if e = os.WriteFile(manifest, []byte(bad), 0600); e != nil {
			t.Fatal(e)
		}
		if _, e = store.LoadStaffBootstrap(manifest); e == nil {
			t.Fatal("ambiguous or oversized manifest")
		}
	}
	if e = os.WriteFile(manifest, b, 0644); e != nil {
		t.Fatal(e)
	}
	if e = os.Chmod(manifest, 0644); e != nil {
		t.Fatal(e)
	}
	if _, e = store.LoadStaffBootstrap(manifest); e == nil {
		t.Fatal("public manifest accepted")
	}
}

func slicesCopy(v []string) []string { return append([]string{}, v...) }
