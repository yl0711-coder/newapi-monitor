//go:build unix

package store

import (
	"bufio"
	"bytes"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestCommitFailureRequiresLookupAndLeavesNoPartialWrite(t *testing.T) {
	s, _ := fixture(t)
	e := s.write(bg, func(c *sql.Conn) error {
		_, e := c.ExecContext(bg, `CREATE TABLE fixture_parent(id INTEGER PRIMARY KEY);
            CREATE TABLE fixture_child(id INTEGER REFERENCES fixture_parent(id) DEFERRABLE INITIALLY DEFERRED)`)
		return e
	})
	if e != nil {
		t.Fatal(e)
	}
	c := command("uncertain")
	_, e = s.Execute(bg, c, func(tx *sql.Conn) (string, error) {
		_, e := tx.ExecContext(bg, "INSERT INTO fixture_child VALUES(1)")
		return "child:one", e
	})
	if !errors.Is(e, ErrCommitUnknown) {
		t.Fatal("commit failure not marked", e)
	}
	if _, e = s.LookupCommand(bg, c); !errors.Is(e, ErrNotFound) {
		t.Fatal("lookup did not establish rollback", e)
	}
	if count(t, s, "fixture_child") != 0 || count(t, s, "ref_dedup") != 0 || count(t, s, "ref_audit") != 0 {
		t.Fatal("partial failed commit")
	}
	if _, e = s.Execute(bg, c, apply("retry-after-proof")); e != nil {
		t.Fatal("connection could not recover", e)
	}
}
func TestEmptyForeignSchemaVersionIsNotOverwritten(t *testing.T) {
	o := Options{Directory: filepath.Join(t.TempDir(), "referral"), Environment: "synthetic"}
	if e := os.Mkdir(o.Directory, 0700); e != nil {
		t.Fatal(e)
	}
	path := filepath.Join(o.Directory, "referral.sqlite")
	f, e := privateFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR)
	if e != nil {
		t.Fatal(e)
	}
	f.Close()
	db, e := openDB(bg, path, false)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	if _, e = db.Exec("PRAGMA user_version=99"); e != nil {
		t.Fatal(e)
	}
	if _, e = Initialize(bg, o); !errors.Is(e, ErrSchema) {
		t.Fatal(e)
	}
	var v int
	if e := db.QueryRow("PRAGMA user_version").Scan(&v); e != nil {
		t.Fatal(e)
	}
	if v != 99 {
		t.Fatal("foreign version changed", v)
	}
}
func TestIdempotencyIncludesReason(t *testing.T) {
	s, _ := fixture(t)
	c := command("same")
	if _, e := s.Execute(bg, c, apply("fixture")); e != nil {
		t.Fatal(e)
	}
	c.Reason = "different instruction"
	if _, e := s.Execute(bg, c, apply("wrong")); !errors.Is(e, ErrConflict) {
		t.Fatal(e)
	}
	if _, e := s.LookupCommand(bg, c); !errors.Is(e, ErrConflict) {
		t.Fatal(e)
	}
}

// This is process-crash/WAL recovery, not a power-loss durability claim.
func TestAbruptProcessExitCommittedAndUncommittedWAL(t *testing.T) {
	for _, mode := range []string{"uncommitted", "committed"} {
		t.Run(mode, func(t *testing.T) {
			s, o := fixture(t)
			s.Close()
			child := exec.Command(os.Args[0], "-test.run=^TestCrashWriterHelper$")
			child.Env = append(os.Environ(), "REFERRAL_CRASH_DIR="+o.Directory, "REFERRAL_CRASH_ID="+o.DatabaseID, "REFERRAL_CRASH_MODE="+mode)
			pipe, e := child.StdoutPipe()
			if e != nil {
				t.Fatal(e)
			}
			var stderr bytes.Buffer
			child.Stderr = &stderr
			if e = child.Start(); e != nil {
				t.Fatal(e)
			}
			defer func() { _ = child.Process.Kill() }() // Cleanup may see an already reaped process.
			ready := make(chan string, 1)
			go func() {
				scan := bufio.NewScanner(pipe)
				for scan.Scan() {
					if scan.Text() == "REFERRAL-CRASH-READY" {
						ready <- scan.Text()
						return
					}
				}
				ready <- "missing readiness"
			}()
			select {
			case line := <-ready:
				if line != "REFERRAL-CRASH-READY" {
					_ = child.Wait() // The missing-readiness diagnostic below is authoritative.
					t.Fatal(line, stderr.String())
				}
			case <-time.After(10 * time.Second):
				_ = child.Process.Kill() // Best effort after readiness deadline.
				_ = child.Wait()
				t.Fatal("child timeout")
			}
			if e = child.Process.Kill(); e != nil {
				t.Fatal(e)
			}
			_ = child.Wait()
			reopened, e := Open(bg, o)
			if e != nil {
				t.Fatal("crash lock not released", e)
			}
			defer reopened.Close()
			want := 0
			if mode == "committed" {
				want = 1
			}
			for _, table := range []string{"ref_engine_lock", "ref_audit", "ref_dedup"} {
				if n := count(t, reopened, table); n != want {
					t.Fatalf("%s %d != %d", table, n, want)
				}
			}
			var integrity string
			if e = reopened.Read(bg, func(tx *sql.Tx) error { return tx.QueryRow("PRAGMA integrity_check").Scan(&integrity) }); e != nil || integrity != "ok" {
				t.Fatal(integrity, e)
			}
		})
	}
}
func TestCrashWriterHelper(t *testing.T) {
	dir := os.Getenv("REFERRAL_CRASH_DIR")
	if dir == "" {
		t.Skip("subprocess only")
	}
	s, e := Open(bg, Options{dir, "synthetic", os.Getenv("REFERRAL_CRASH_ID")})
	if e != nil {
		t.Fatal(e)
	}
	hang := func() {
		fmt.Println("REFERRAL-CRASH-READY")
		for {
			time.Sleep(time.Hour)
		}
	}
	_, e = s.Execute(bg, command("crash"), func(c *sql.Conn) (string, error) {
		ref, e := apply("crash")(c)
		if e == nil && os.Getenv("REFERRAL_CRASH_MODE") == "uncommitted" {
			hang()
		}
		return ref, e
	})
	if e != nil {
		t.Fatal(e)
	}
	if !strings.Contains(os.Getenv("REFERRAL_CRASH_MODE"), "committed") {
		t.Fatal("bad mode")
	}
	hang()
}

func TestWALReadSnapshotDoesNotMixNewWrites(t *testing.T) {
	s, _ := fixture(t)
	e := s.Read(bg, func(tx *sql.Tx) error {
		var first, second int
		if e := tx.QueryRow("SELECT count(*) FROM ref_engine_lock").Scan(&first); e != nil {
			return e
		}
		if _, e := s.Execute(bg, command("new-write"), apply("main")); e != nil {
			return e
		}
		if e := tx.QueryRow("SELECT count(*) FROM ref_engine_lock").Scan(&second); e != nil {
			return e
		}
		if first != 0 || second != 0 {
			t.Fatal("mixed read versions", first, second)
		}
		return nil
	})
	if e != nil {
		t.Fatal(e)
	}
	if count(t, s, "ref_engine_lock") != 1 {
		t.Fatal("writer did not commit")
	}
}
