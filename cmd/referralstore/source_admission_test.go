//go:build unix

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
)

func TestSourceRegistrationCLIExplicitPinnedAndOffline(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "real-cli-fixture")
	var out bytes.Buffer
	if err := run(ctx, []string{"-initialize", "-directory", dir, "-environment", "real"}, &out); err != nil {
		t.Fatal(err)
	}
	var id store.Identity
	if json.Unmarshal(out.Bytes(), &id) != nil {
		t.Fatal("identity")
	}
	o := store.Options{Directory: dir, Environment: "real", DatabaseID: id.DatabaseID}
	s, err := store.Open(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	r, err := s.Recovery(ctx)
	if err != nil {
		t.Fatal(err)
	}
	manifest := store.SourceBinding{Schema: "referral-source-binding/1", DatabaseID: id.DatabaseID, RecoveryID: r.Incarnation, SiteID: "main-fixture", SourceEpoch: "e1", NamespaceProof: "fixture-independent-source-proof", LocatorSHA256: strings.Repeat("a", 64), EvidenceRef: "fixture-proof", ApprovedBy: "fixture-source-owner", HistoryFrom: 1793462400, HistoryUntil: 1796054400}
	raw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "source.json")
	if err = os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	h := sha256.Sum256(raw)
	pin := hex.EncodeToString(h[:])
	args := []string{"-register-source-binding", "-directory", dir, "-environment", "real", "-database-id", id.DatabaseID, "-manifest", path, "-manifest-sha256", pin, "-actor", "fixture-operator", "-operation-key", "register", "-reason", "synthetic source proof"}
	if err = run(ctx, args, &out); err == nil {
		t.Fatal("CLI bypassed live writer lock")
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if err = run(ctx, args, &out); err != nil {
		t.Fatal(err)
	}
	var registered store.Outcome
	if json.Unmarshal(out.Bytes(), &registered) != nil || len(registered.Resource) != 64 {
		t.Fatal("registration outcome")
	}
	bad := append([]string(nil), args...)
	for i, v := range bad {
		if v == pin {
			bad[i] = strings.Repeat("0", 64)
		}
	}
	if err = run(ctx, bad, &out); err == nil {
		t.Fatal("unpinned manifest admitted")
	}
	if err = run(ctx, append(args, "-inspect"), &out); err == nil {
		t.Fatal("ambiguous action")
	}
	revoke := []string{"-revoke-source-binding", "-directory", dir, "-environment", "real", "-database-id", id.DatabaseID, "-object-id", registered.Resource, "-evidence-ref", "fixture-withdrawal", "-actor", "fixture-operator", "-operation-key", "withdraw", "-reason", "fixture withdrawn"}
	if err = run(ctx, revoke, &out); err != nil {
		t.Fatal(err)
	}
	if err = run(ctx, args, &out); err == nil {
		t.Fatal("old manifest replay revived binding")
	}
}
