package main

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"log/slog"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/yl0711-coder/newapi-monitor/monitor"
)

func TestServiceRegistersShutdownBeforeContextAwareConstruction(t *testing.T) {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "main.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	var signalAt, constructorAt token.Pos
	for _, decl := range f.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Name.Name != "run" {
			continue
		}
		ast.Inspect(fn.Body, func(node ast.Node) bool {
			call, ok := node.(*ast.CallExpr)
			if !ok {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			pkg, ok := sel.X.(*ast.Ident)
			if ok && pkg.Name == "signal" && sel.Sel.Name == "NotifyContext" {
				signalAt = call.Pos()
			}
			if ok && pkg.Name == "monitor" && sel.Sel.Name == "NewWithContext" {
				constructorAt = call.Pos()
			}
			return true
		})
	}
	if signalAt == token.NoPos || constructorAt <= signalAt {
		t.Fatal("service must register shutdown before context-aware startup")
	}
}

func TestStartupSignalHelperProcess(t *testing.T) {
	if os.Getenv("NEXUS_STARTUP_SIGTERM_TEST") != "1" {
		return
	}
	// Match the actual command's logger so the parent can synchronize on a
	// startup boundary rather than a machine-speed-dependent delay.
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stdout, nil)))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer stop()
	m, err := monitor.NewWithContext(ctx, monitor.Settings{
		StorePath: os.Getenv("NEXUS_STARTUP_MAIN"), UsageFactsStorePath: os.Getenv("NEXUS_STARTUP_FACTS"),
		StoreBackupDir: os.Getenv("NEXUS_STARTUP_BACKUPS"), StoreBackupEnabled: false,
		LocalSnapshotOnly: true, SessionSecret: "synthetic-startup-signal-test", AlertsDisabled: true,
	})
	if m != nil {
		m.Close()
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("SIGTERM did not cancel constructor: %v", err)
	}
	fmt.Println("STARTUP_CANCELED_WITHOUT_HTTP")
}

func TestStartupSIGTERMCancelsLockedSourceAndPreservesDatabase(t *testing.T) {
	dir := t.TempDir()
	mainPath, factsPath := filepath.Join(dir, "main.db"), filepath.Join(dir, "facts.db")
	var mainDB *sql.DB
	for _, path := range []string{mainPath, factsPath} {
		db, err := sql.Open("sqlite", path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		if _, err := db.Exec("CREATE TABLE startup_guard(id INTEGER PRIMARY KEY, value TEXT); INSERT INTO startup_guard VALUES(1,'safe')"); err != nil {
			t.Fatal(err)
		}
		if path == mainPath {
			mainDB = db
		}
	}
	tx, err := mainDB.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.Exec("UPDATE startup_guard SET value='held' WHERE id=1"); err != nil {
		t.Fatal(err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestStartupSignalHelperProcess$")
	cmd.Env = []string{"NEXUS_STARTUP_SIGTERM_TEST=1", "NEXUS_STARTUP_MAIN=" + mainPath,
		"NEXUS_STARTUP_FACTS=" + factsPath, "NEXUS_STARTUP_BACKUPS=" + filepath.Join(dir, "backups")}
	pipe, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	started, drained := make(chan struct{}), make(chan struct{})
	var once sync.Once
	var output bytes.Buffer
	waited := false
	go func() {
		defer close(drained)
		s := bufio.NewScanner(pipe)
		for s.Scan() {
			if output.Len()+len(s.Bytes()) < 65536 {
				output.Write(s.Bytes())
				output.WriteByte('\n')
			}
			if strings.Contains(s.Text(), "phase=source_write_gate role=main event=start") {
				once.Do(func() { close(started) })
			}
		}
	}()
	defer func() {
		if !waited {
			_ = cmd.Process.Kill()
			<-drained
			_ = cmd.Wait()
		}
	}()
	select {
	case <-started:
		if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
	case <-drained:
		err := cmd.Wait()
		waited = true
		t.Fatalf("child exited before controlled source lock: %v %s %s", err, output.String(), stderr.String())
	case <-ctx.Done():
		<-drained
		_ = cmd.Wait()
		waited = true
		t.Fatalf("child did not reach controlled source lock: %s %s", output.String(), stderr.String())
	}
	<-drained
	err = cmd.Wait()
	waited = true
	if err != nil || !strings.Contains(output.String(), "STARTUP_CANCELED_WITHOUT_HTTP") {
		t.Fatalf("signal cancellation failed: %v %s %s", err, output.String(), stderr.String())
	}
	_ = tx.Rollback()
	var value string
	if err := mainDB.QueryRow("SELECT value FROM startup_guard WHERE id=1").Scan(&value); err != nil || value != "safe" {
		t.Fatalf("startup cancellation changed source: value=%q err=%v", value, err)
	}
}
