package main

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
	"path/filepath"
	"testing"
)

func TestOfflineRecoveryCLIRequiresClearance(t *testing.T) {
	ctx := context.Background()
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
	old, e := s.Recovery(ctx)
	if e != nil {
		t.Fatal(e)
	}
	s.Close()
	base := []string{"-directory", o.Directory, "-environment", "synthetic", "-database-id", o.DatabaseID}
	args := append(append([]string{}, base...), "-begin-recovery", "-expected-incarnation", old.Incarnation, "-expected-epoch", "1", "-actor", "operator", "-operation-key", "begin", "-reason", "fixture restore", "-evidence-ref", "verified-backup")
	var out bytes.Buffer
	if e = run(ctx, args, &out); e != nil {
		t.Fatal(e)
	}
	var got struct{ Recovery store.Recovery }
	if e = json.Unmarshal(out.Bytes(), &got); e != nil || got.Recovery.State != "quarantined" {
		t.Fatal(e)
	}
	out.Reset()
	incomplete := append(append([]string{}, base...), "-complete-recovery")
	if e = run(ctx, incomplete, &out); e == nil {
		t.Fatal("auto clearance")
	}
	complete := append(append([]string{}, base...), "-complete-recovery", "-expected-incarnation", got.Recovery.Incarnation, "-expected-epoch", "2", "-actor", "operator", "-operation-key", "complete", "-reason", "fixture checked", "-data-proof", "data-proof", "-access-proof", "access-proof", "-in-flight-proof", "bank-proof")
	if e = run(ctx, complete, &out); e != nil {
		t.Fatal(e)
	}
	out.Reset()
	if e = run(ctx, append(append([]string{}, base...), "-recovery-status"), &out); e != nil {
		t.Fatal(e)
	}
	var now store.Recovery
	if e := json.Unmarshal(out.Bytes(), &now); e != nil {
		t.Fatal(e)
	}
	if now.State != "active" || now.Incarnation != got.Recovery.Incarnation {
		t.Fatal(now)
	}
}
