package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
)

func TestArgumentsRejectBeforeReadingTarget(t *testing.T) {
	for _, args := range [][]string{
		{"--apply"}, {"--confirm=APPLY_SITE_USAGE_SCHEMA"},
		{"--apply", "--confirm=wrong"}, {"--unknown=do-not-echo-this-secret"}, {"unexpected"},
	} {
		var out bytes.Buffer
		getenv := func(string) string { t.Fatal("target accessed before validation"); return "" }
		if code := run(context.Background(), args, getenv, &out, &out); code != 2 || strings.Contains(out.String(), "do-not-echo") {
			t.Fatal(code, out.String())
		}
	}
}

func TestMissingTargetNeverUsesOtherEnvironment(t *testing.T) {
	var out bytes.Buffer
	getenv := func(name string) string {
		if name != "SITE_USAGE_DATABASE_URL" {
			t.Fatal("read unrelated environment", name)
		}
		return ""
	}
	if code := run(context.Background(), nil, getenv, &out, &out); code != 2 {
		t.Fatal(code)
	}
}

func TestHelpNeedsNoDatabase(t *testing.T) {
	var out bytes.Buffer
	getenv := func(string) string { t.Fatal("help read environment"); return "" }
	if code := run(context.Background(), []string{"--help"}, getenv, &out, &out); code != 0 {
		t.Fatal(code)
	}
}

func TestCanceledCallReturnsRedactedError(t *testing.T) {
	for _, args := range [][]string{nil, {"--apply", "--confirm=APPLY_SITE_USAGE_SCHEMA"}} {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		var out bytes.Buffer
		getenv := func(string) string { return "postgres://synthetic-secret@127.0.0.1:1/no-network?sslmode=disable" }
		if code := run(ctx, args, getenv, &out, &out); code != 1 || strings.Contains(out.String(), "synthetic-secret") || strings.Contains(out.String(), "127.0.0.1") {
			t.Fatal(code, out.String())
		}
	}
}
