package main

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
	"os"
	"path/filepath"
	"testing"
)

func TestExplicitCLIInstallAndInspect(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "referral")
	args := []string{"-directory", dir, "-environment", "synthetic"}
	var out bytes.Buffer
	if e := run(context.Background(), append(append([]string{}, args...), "-initialize"), &out); e != nil {
		t.Fatal(e)
	}
	var id store.Identity
	if e := json.Unmarshal(out.Bytes(), &id); e != nil {
		t.Fatal(e)
	}
	out.Reset()
	if e := run(context.Background(), append(append([]string{}, args...), "-inspect", "-database-id", id.DatabaseID), &out); e != nil {
		t.Fatal(e)
	}
	var got store.Identity
	if e := json.Unmarshal(out.Bytes(), &got); e != nil {
		t.Fatal(e)
	}
	if got != id {
		t.Fatal("identity changed")
	}
}
func TestCLIMissingActionAndBadFlagsHaveNoSideEffects(t *testing.T) {
	for _, args := range [][]string{{}, {"-initialize", "-inspect"}, {"-initialize", "-unknown"}, {"-initialize", "positional"}, {"-inspect"}} {
		var out bytes.Buffer
		if e := run(context.Background(), args, &out); e == nil || out.Len() != 0 {
			t.Fatal(args, e)
		}
	}
	dir := filepath.Join(t.TempDir(), "no-side-effect")
	if e := run(context.Background(), []string{"-directory", dir, "-environment", "synthetic"}, &bytes.Buffer{}); e == nil {
		t.Fatal("implicit action")
	}
	if _, e := os.Stat(dir); !os.IsNotExist(e) {
		t.Fatal("implicit write", e)
	}
}
