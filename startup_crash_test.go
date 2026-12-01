package main

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yl0711-coder/newapi-monitor/monitor"
)

// Pause after a durable temporary manifest, before atomic pair publication.
// This exercises an ungraceful process loss, NOT a hardware power-loss claim.
type startupCrashPauseHandler struct{ slog.Handler }

func (h startupCrashPauseHandler) Handle(ctx context.Context, r slog.Record) error {
	if err := h.Handler.Handle(ctx, r); err != nil {
		return err
	}
	fields := map[string]string{}
	r.Attrs(func(a slog.Attr) bool { fields[a.Key] = a.Value.String(); return true })
	if fields["phase"] == "snapshot_manifest_sync" && fields["event"] == "finish" && fields["ok"] == "true" {
		// No hook is present in production code. Only the child test's logger
		// holds the process at this otherwise short, deterministic boundary.
		_, _ = os.Stdout.WriteString("CRASH_BEFORE_PAIR_PUBLICATION\n")
		time.Sleep(time.Hour)
	}
	return nil
}

func TestStartupCrashHelperProcess(t *testing.T) {
	if os.Getenv("NEXUS_STARTUP_CRASH_TEST") != "1" {
		return
	}
	slog.SetDefault(slog.New(startupCrashPauseHandler{slog.NewTextHandler(os.Stdout, nil)}))
	m, err := monitor.NewWithContext(t.Context(), monitor.Settings{
		StorePath: os.Getenv("NEXUS_STARTUP_MAIN"), UsageFactsStorePath: os.Getenv("NEXUS_STARTUP_FACTS"),
		StoreBackupDir: os.Getenv("NEXUS_STARTUP_BACKUPS"), StoreBackupEnabled: false,
		LocalSnapshotOnly: true, SessionSecret: "synthetic-startup-crash-test", AlertsDisabled: true,
	})
	if m != nil {
		m.Close()
	}
	t.Fatalf("child passed the intended crash boundary: %v", err)
}

func TestStartupSIGKILLBeforePairPublicationCanRestartWithoutLosingCommittedWAL(t *testing.T) {
	dir := t.TempDir()
	paths := []string{filepath.Join(dir, "main.db"), filepath.Join(dir, "facts.db")}
	for _, path := range paths {
		db, err := sql.Open("sqlite", path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		if _, err := db.Exec("PRAGMA journal_mode=WAL; CREATE TABLE crash_guard(id INTEGER PRIMARY KEY, value TEXT); INSERT INTO crash_guard VALUES(1,'committed-before-crash')"); err != nil {
			t.Fatal(err)
		}
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	backups := filepath.Join(dir, "backups")
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestStartupCrashHelperProcess$")
	cmd.Env = []string{"NEXUS_STARTUP_CRASH_TEST=1", "NEXUS_STARTUP_MAIN=" + paths[0],
		"NEXUS_STARTUP_FACTS=" + paths[1], "NEXUS_STARTUP_BACKUPS=" + backups}
	pipe, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	reached, drained := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(drained)
		scanner := bufio.NewScanner(pipe)
		for scanner.Scan() {
			if scanner.Text() == "CRASH_BEFORE_PAIR_PUBLICATION" {
				close(reached)
			}
		}
	}()
	defer func() { _ = cmd.Process.Kill(); <-drained }()
	select {
	case <-reached:
	case <-drained:
		_ = cmd.Wait()
		t.Fatalf("child exited before crash boundary: %s", stderr.String())
	case <-ctx.Done():
		t.Fatal("child never reached crash boundary")
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	<-drained
	if err := cmd.Wait(); err == nil {
		t.Fatal("child was not forcibly terminated")
	}
	staged, _ := filepath.Glob(filepath.Join(backups, ".pre-migrate-*.tmp", "READY"))
	published, _ := filepath.Glob(filepath.Join(backups, "pre-migrate-*", "READY"))
	refs, _ := filepath.Glob(filepath.Join(backups, ".pre-migration-plan-*.json"))
	if len(staged) != 1 || len(published) != 0 || len(refs) != 0 {
		t.Fatalf("unfinished pair became a rollback reference: staged=%d published=%d refs=%d", len(staged), len(published), len(refs))
	}
	m, err := monitor.NewWithContext(t.Context(), monitor.Settings{StorePath: paths[0], UsageFactsStorePath: paths[1],
		StoreBackupDir: backups, LocalSnapshotOnly: true, SessionSecret: "synthetic-restart-test", AlertsDisabled: true})
	if err != nil {
		t.Fatalf("restart failed after ungraceful startup loss: %v", err)
	}
	m.Close()
	for _, path := range paths {
		db, err := sql.Open("sqlite", path)
		if err != nil {
			t.Fatal(err)
		}
		var value string
		err = db.QueryRow("SELECT value FROM crash_guard WHERE id=1").Scan(&value)
		_ = db.Close()
		if err != nil || value != "committed-before-crash" {
			t.Fatalf("restart lost committed source data: %q %v", value, err)
		}
	}
	refs, _ = filepath.Glob(filepath.Join(backups, ".pre-migration-plan-*.json"))
	published, _ = filepath.Glob(filepath.Join(backups, "pre-migrate-*", "READY"))
	if len(refs) != 1 || len(published) != 1 || strings.Contains(published[0], ".tmp") {
		t.Fatal("restart did not create one complete, independently published rollback pair")
	}
}
