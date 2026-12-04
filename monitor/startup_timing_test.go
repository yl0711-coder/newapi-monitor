package monitor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestStartupOperationLogsBoundedMetadataWithoutErrorContent(t *testing.T) {
	var out bytes.Buffer
	timer := &startupTimer{logger: slog.New(slog.NewJSONHandler(&out, nil))}
	want := errors.New("secret-token SQL customer-name /private/evidence")
	if got := timer.snapshotOperation(t.Context(), "snapshot_copy", "main", func() error { return want }); !errors.Is(got, want) {
		t.Fatalf("diagnostic wrapper changed operation error: %v", got)
	}
	if strings.Contains(out.String(), "secret-token") || strings.Contains(out.String(), "customer-name") || strings.Contains(out.String(), "/private") {
		t.Fatal("startup log exposed raw operation error")
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected one start and finish, got%d", len(lines))
	}
	for i, line := range lines {
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatal(err)
		}
		if record["phase"] != "snapshot_copy" || record["role"] != "main" {
			t.Fatalf("missing stable phase identity: %v", record)
		}
		if i == 0 && record["event"] != "start" {
			t.Fatal("missing start record")
		}
		if i == 1 && (record["event"] != "finish" || record["ok"] != false || record["error_class"] != "operation_failed") {
			t.Fatalf("incorrect failure classification: %v", record)
		}
	}
}

func TestStartupOperationHonorsCancellationWithAndWithoutLogging(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, timer := range []*startupTimer{nil, {logger: slog.New(slog.NewTextHandler(io.Discard, nil))}} {
		run := false
		err := timer.snapshotOperation(ctx, "source_inventory", "facts", func() error { run = true; return nil })
		if run || !errors.Is(err, context.Canceled) {
			t.Fatal("canceled operation ran or lost cancellation")
		}
	}
	ctx2, cancel2 := context.WithCancel(t.Context())
	defer cancel2()
	sqliteErr := errors.New("SQLite interrupted")
	var timer *startupTimer
	err := timer.snapshotOperation(ctx2, "source_inventory", "main", func() error { cancel2(); return sqliteErr })
	if !errors.Is(err, context.Canceled) || !errors.Is(err, sqliteErr) {
		t.Fatal("cancellation must preserve both context and original failure")
	}
}

func TestStartupErrorClassesAreStableAndSanitized(t *testing.T) {
	for _, item := range []struct {
		err  error
		want string
	}{{nil, "none"}, {context.Canceled, "canceled"}, {context.DeadlineExceeded, "deadline"},
		{&os.PathError{Op: "write", Path: "secret", Err: syscall.ENOSPC}, "disk_full"},
		{os.ErrPermission, "permission"}, {io.ErrShortWrite, "short_write"}, {errors.New("unknown secret"), "operation_failed"}} {
		if got := startupErrorClass(item.err); got != item.want {
			t.Fatalf("class=%q want%q", got, item.want)
		}
	}
}

func TestStartupFileDigestCancellationLeavesInputUnchanged(t *testing.T) {
	path := filepath.Join(t.TempDir(), "source")
	if err := os.WriteFile(path, []byte("retained"), 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := fileSHA256Context(ctx, path); !errors.Is(err, context.Canceled) {
		t.Fatalf("digest ignored cancellation: %v", err)
	}
	if raw, err := os.ReadFile(path); err != nil || string(raw) != "retained" {
		t.Fatal("digest mutated input")
	}
}

func TestStartupParentDoesNotExtendCallerDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	parent, err := storeStartupParent([]context.Context{ctx})
	if err != nil || parent != ctx {
		t.Fatal("startup replaced caller context")
	}
	for _, parents := range [][]context.Context{{nil}, {ctx, ctx}} {
		if _, err := storeStartupParent(parents); err == nil {
			t.Fatal("ambiguous startup parent accepted")
		}
	}
}
