//go:build unix

package store

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var bg = context.Background()

func fixture(t *testing.T) (*Store, Options) {
	return fixtureEnvironment(t, "synthetic")
}
func fixtureEnvironment(t *testing.T, environment string) (*Store, Options) {
	t.Helper()
	o := Options{Directory: filepath.Join(t.TempDir(), "referral"), Environment: environment}
	id, e := Initialize(bg, o)
	if e != nil {
		t.Fatal(e)
	}
	o.DatabaseID = id.DatabaseID
	s, e := Open(bg, o)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() {
		if e := s.Close(); e != nil {
			t.Error(e)
		}
	})
	return s, o
}
func count(t *testing.T, s *Store, table string) int {
	t.Helper()
	var n int
	if e := s.Read(bg, func(tx *sql.Tx) error { return tx.QueryRow("SELECT count(*) FROM " + table).Scan(&n) }); e != nil {
		t.Fatal(e)
	}
	return n
}
func command(key string) Command {
	return Command{"staff:main:e1:101", "fixture.create", key, digest("fixture-v1"), "synthetic regression"}
}
func apply(scope string) func(*sql.Conn) (string, error) {
	return func(c *sql.Conn) (string, error) {
		_, e := c.ExecContext(bg, "INSERT INTO ref_engine_lock VALUES(?,'e1','2026-11','referral','proof:synthetic',1)", scope)
		return "scope:" + scope, e
	}
}
func TestExplicitInstallAndDiskReopen(t *testing.T) {
	s, o := fixture(t)
	got, e := s.Execute(bg, command("one"), apply("main"))
	if e != nil || got.Replayed {
		t.Fatal(got, e)
	}
	id := s.Identity()
	if e = s.Close(); e != nil {
		t.Fatal(e)
	}
	again, e := Initialize(bg, o)
	if e != nil || again != id {
		t.Fatal("idempotent migration", again, e)
	}
	s2, e := Open(bg, o)
	if e != nil {
		t.Fatal(e)
	}
	defer s2.Close()
	out, e := s2.Execute(bg, command("one"), func(*sql.Conn) (string, error) { t.Fatal("replay applied"); return "", nil })
	if e != nil || !out.Replayed || out.Resource != "scope:main" || count(t, s2, "ref_engine_lock") != 1 || count(t, s2, "ref_audit") != 1 {
		t.Fatal(out, e)
	}
}
func TestOpenNeverCreatesOrMigrates(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "missing")
	if _, e := Open(bg, Options{dir, "synthetic", strings.Repeat("a", 32)}); e == nil {
		t.Fatal("created")
	}
	if _, e := os.Stat(dir); !errors.Is(e, os.ErrNotExist) {
		t.Fatal(e)
	}
	s, o := fixture(t)
	s.Close()
	db, e := openDB(bg, filepath.Join(o.Directory, "referral.sqlite"), false)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = db.Exec("PRAGMA user_version=" + strconv.Itoa(SchemaVersion+1)); e != nil {
		t.Fatal(e)
	}
	db.Close()
	if _, e = Open(bg, o); !errors.Is(e, ErrSchema) {
		t.Fatal(e)
	}
	db, e = openDB(bg, filepath.Join(o.Directory, "referral.sqlite"), false)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	var v int
	if e = db.QueryRow("PRAGMA user_version").Scan(&v); e != nil || v != SchemaVersion+1 {
		t.Fatal("open changed schema", v, e)
	}
}
func TestRejectOtherDatabaseWithoutMutation(t *testing.T) {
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
	if _, e = db.Exec("CREATE TABLE other(x INTEGER); INSERT INTO other VALUES(42)"); e != nil {
		t.Fatal(e)
	}
	var before, after string
	if e := db.QueryRow("SELECT sql FROM sqlite_master WHERE name='other'").Scan(&before); e != nil {
		t.Fatal(e)
	}
	if _, e = Initialize(bg, o); !errors.Is(e, ErrIdentity) {
		t.Fatal(e)
	}
	if e := db.QueryRow("SELECT sql FROM sqlite_master WHERE name='other'").Scan(&after); e != nil {
		t.Fatal(e)
	}
	var n int
	if e := db.QueryRow("SELECT x FROM other").Scan(&n); e != nil {
		t.Fatal(e)
	}
	if before != after || n != 42 {
		t.Fatal("original database changed")
	}
	if e := db.QueryRow("SELECT count(*) FROM sqlite_master WHERE name LIKE 'ref_%'").Scan(&n); e != nil {
		t.Fatal(e)
	}
	if n != 0 {
		t.Fatal("partial schema", n)
	}
}
func TestIdentityModeAndMigrationDigest(t *testing.T) {
	s, o := fixture(t)
	s.Close()
	for _, bad := range []Options{{o.Directory, "real", o.DatabaseID}, {o.Directory, "synthetic", strings.Repeat("a", 32)}, {o.Directory, "synthetic", ""}} {
		if st, e := Open(bg, bad); e == nil {
			st.Close()
			t.Fatal("wrong identity accepted")
		}
	}
	db, e := openDB(bg, filepath.Join(o.Directory, "referral.sqlite"), false)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = db.Exec("UPDATE ref_schema_migration SET digest=?", strings.Repeat("a", 64)); e != nil {
		t.Fatal(e)
	}
	db.Close()
	if _, e = Open(bg, o); !errors.Is(e, ErrSchema) {
		t.Fatal(e)
	}
	if _, e = Initialize(bg, o); !errors.Is(e, ErrSchema) {
		t.Fatal(e)
	}
}
func TestSingleWriterLockAndRelease(t *testing.T) {
	s, o := fixture(t)
	if st, e := Open(bg, o); !errors.Is(e, ErrBusy) {
		if st != nil {
			st.Close()
		}
		t.Fatal(e)
	}
	// A separate OS process must also be refused.
	cmd := exec.Command(os.Args[0], "-test.run=^TestProcessWriterLock$")
	cmd.Env = append(os.Environ(), "REFERRAL_LOCK_DIR="+o.Directory, "REFERRAL_LOCK_ID="+o.DatabaseID)
	if out, e := cmd.CombinedOutput(); e != nil {
		t.Fatal(string(out), e)
	}
	s.Close()
	s2, e := Open(bg, o)
	if e != nil {
		t.Fatal(e)
	}
	s2.Close()
}
func TestProcessWriterLock(t *testing.T) {
	dir := os.Getenv("REFERRAL_LOCK_DIR")
	if dir == "" {
		t.Skip("subprocess only")
	}
	st, e := Open(bg, Options{dir, "synthetic", os.Getenv("REFERRAL_LOCK_ID")})
	if st != nil {
		st.Close()
	}
	if !errors.Is(e, ErrBusy) {
		t.Fatal("process lock", e)
	}
}
func TestPrivatePathsAndHardlinks(t *testing.T) {
	for _, kind := range []string{"directory-mode", "directory-link", "database-link", "database-hardlink", "lock-link"} {
		t.Run(kind, func(t *testing.T) {
			s, o := fixture(t)
			s.Close()
			switch kind {
			case "directory-mode":
				if e := os.Chmod(o.Directory, 0755); e != nil {
					t.Fatal(e)
				}
			case "directory-link":
				p := filepath.Join(t.TempDir(), "link")
				if e := os.Symlink(o.Directory, p); e != nil {
					t.Fatal(e)
				}
				o.Directory = p
			case "database-link":
				p := filepath.Join(o.Directory, "referral.sqlite")
				target := p + ".original"
				if e := os.Rename(p, target); e != nil {
					t.Fatal(e)
				}
				if e := os.Symlink(target, p); e != nil {
					t.Fatal(e)
				}
			case "database-hardlink":
				if e := os.Link(filepath.Join(o.Directory, "referral.sqlite"), filepath.Join(o.Directory, "alias")); e != nil {
					t.Fatal(e)
				}
			case "lock-link":
				p := filepath.Join(o.Directory, "writer.lock")
				if e := os.Remove(p); e != nil {
					t.Fatal(e)
				}
				if e := os.Symlink(filepath.Join(o.Directory, "referral.sqlite"), p); e != nil {
					t.Fatal(e)
				}
			}
			st, e := Open(bg, o)
			if st != nil {
				st.Close()
			}
			if e == nil {
				t.Fatal("unsafe path accepted")
			}
		})
	}
}
func TestReadPoolForeignKeysAndImmutableAudit(t *testing.T) {
	s, _ := fixture(t)
	if _, e := s.Execute(bg, command("one"), apply("main")); e != nil {
		t.Fatal(e)
	}
	if e := s.Read(bg, func(tx *sql.Tx) error {
		_, e := tx.Exec("INSERT INTO ref_engine_lock VALUES('other','e1','2026-11','referral','proof',1)")
		return e
	}); e == nil {
		t.Fatal("read wrote")
	}
	for _, q := range []string{"UPDATE ref_audit SET reason='changed'", "DELETE FROM ref_audit", "DELETE FROM ref_dedup", "UPDATE ref_dedup SET result_ref='other'", "INSERT INTO ref_dedup VALUES('a','b','c','" + strings.Repeat("0", 64) + "','r',999)"} {
		e := s.write(bg, func(c *sql.Conn) error { _, e := c.ExecContext(bg, q); return e })
		if e == nil {
			t.Fatal("constraint absent", q)
		}
	}
	if count(t, s, "ref_audit") != 1 || count(t, s, "ref_dedup") != 1 {
		t.Fatal("audit mutated")
	}
}
func TestEveryReadConnectionIsQueryOnly(t *testing.T) {
	s, _ := fixture(t)
	var all []*sql.Conn
	defer func() {
		for _, c := range all {
			c.Close()
		}
	}()
	for i := 0; i < 4; i++ {
		c, e := s.reader.Conn(bg)
		if e != nil {
			t.Fatal(e)
		}
		all = append(all, c)
		for name, want := range map[string]int{"query_only": 1, "foreign_keys": 1, "synchronous": 2} {
			var got int
			if e = c.QueryRowContext(bg, "PRAGMA "+name).Scan(&got); e != nil || got != want {
				t.Fatal(name, got, e)
			}
		}
	}
}
func TestCommandConflictRollbackAndLookup(t *testing.T) {
	s, _ := fixture(t)
	c := command("same")
	if _, e := s.LookupCommand(bg, c); !errors.Is(e, ErrNotFound) {
		t.Fatal(e)
	}
	out, e := s.Execute(bg, c, apply("main"))
	if e != nil {
		t.Fatal(e)
	}
	c.RequestDigest = digest("different")
	if _, e = s.Execute(bg, c, apply("should-not-run")); !errors.Is(e, ErrConflict) {
		t.Fatal(e)
	}
	if _, e = s.LookupCommand(bg, c); !errors.Is(e, ErrConflict) {
		t.Fatal(e)
	}
	c = command("same")
	got, e := s.LookupCommand(bg, c)
	if e != nil || got.Resource != out.Resource {
		t.Fatal(got, e)
	}
	sentinel := errors.New("injected failure after first write")
	_, e = s.Execute(bg, command("fail"), func(tx *sql.Conn) (string, error) {
		_, e := apply("rollback")(tx)
		if e != nil {
			return "", e
		}
		return "", sentinel
	})
	if !errors.Is(e, sentinel) || count(t, s, "ref_engine_lock") != 1 || count(t, s, "ref_audit") != 1 {
		t.Fatal(e)
	}
	if _, e = s.Execute(bg, command("fail"), apply("rollback")); e != nil {
		t.Fatal("retry", e)
	}
}
func TestAuditInsertionFailureRollsBackAll(t *testing.T) {
	s, _ := fixture(t)
	if e := s.write(bg, func(c *sql.Conn) error {
		_, e := c.ExecContext(bg, "CREATE TRIGGER fail_audit BEFORE INSERT ON ref_audit BEGIN SELECT RAISE(ABORT,'injected'); END")
		return e
	}); e != nil {
		t.Fatal(e)
	}
	if _, e := s.Execute(bg, command("one"), apply("main")); e == nil {
		t.Fatal("fault ignored")
	}
	for _, table := range []string{"ref_engine_lock", "ref_audit", "ref_dedup"} {
		if count(t, s, table) != 0 {
			t.Fatal("partial write", table)
		}
	}
}
func TestCancellationAndPanicReleaseTransaction(t *testing.T) {
	s, _ := fixture(t)
	ctx, cancel := context.WithCancel(bg)
	if _, e := s.Execute(ctx, command("cancel"), func(c *sql.Conn) (string, error) {
		if _, e := apply("cancelled")(c); e != nil {
			return "", e
		}
		cancel()
		return "", ctx.Err()
	}); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Error("panic not propagated")
			}
		}()
		if _, e := s.Execute(bg, command("panic"), func(c *sql.Conn) (string, error) {
			if _, e := apply("panic")(c); e != nil {
				return "", e
			}
			panic("fixture fault")
		}); e != nil {
			t.Fatal(e)
		}
	}()
	if count(t, s, "ref_engine_lock") != 0 {
		t.Fatal("rollback failed")
	}
	if _, e := s.Execute(bg, command("after"), apply("after")); e != nil {
		t.Fatal("connection poisoned", e)
	}
}
func TestConcurrentSameCommandExactlyOnce(t *testing.T) {
	s, _ := fixture(t)
	var applied atomic.Int32
	var wg sync.WaitGroup
	failures := make(chan error, 16)
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				_, e := s.Execute(bg, command("same"), func(tx *sql.Conn) (string, error) { applied.Add(1); return apply("same")(tx) })
				if errors.Is(e, ErrBusy) {
					time.Sleep(time.Millisecond)
					continue
				}
				if e != nil {
					failures <- e
				}
				return
			}
			failures <- ErrBusy
		}()
	}
	wg.Wait()
	close(failures)
	for e := range failures {
		t.Error(e)
	}
	if applied.Load() != 1 || count(t, s, "ref_engine_lock") != 1 || count(t, s, "ref_audit") != 1 {
		t.Fatal("not exactly once", applied.Load())
	}
}
func TestEngineScopeCannotSwitchOrChangeProof(t *testing.T) {
	s, _ := fixture(t)
	scope := EngineScope{"main", "e1", "2026-11"}
	if _, e := s.RegisterEngine(bg, "actor", "one", "fixture", scope, "legacy", "proof"); e != nil {
		t.Fatal(e)
	}
	for _, v := range []struct{ engine, proof string }{{"referral", "proof"}, {"legacy", "different"}} {
		if _, e := s.RegisterEngine(bg, "actor", "other"+v.engine, "fixture", scope, v.engine, v.proof); !errors.Is(e, ErrConflict) {
			t.Fatal(e)
		}
	}
	scope.SourceEpoch = "e2"
	if _, e := s.RegisterEngine(bg, "actor", "new-epoch", "fixture", scope, "referral", "proof"); e != nil {
		t.Fatal(e)
	}
	if count(t, s, "ref_engine_lock") != 2 {
		t.Fatal("cross source collision")
	}
}
func TestCloseAndInvalidInput(t *testing.T) {
	s, _ := fixture(t)
	for _, c := range []Command{{}, command("bad\nkey")} {
		if _, e := s.Execute(bg, c, apply("bad")); !errors.Is(e, ErrInvalid) {
			t.Fatal(e)
		}
	}
	s.Close()
	s.Close()
	if e := s.Read(bg, func(*sql.Tx) error { return nil }); !errors.Is(e, ErrClosed) {
		t.Fatal(e)
	}
	if _, e := s.Execute(bg, command("closed"), apply("bad")); !errors.Is(e, ErrClosed) {
		t.Fatal(e)
	}
}
