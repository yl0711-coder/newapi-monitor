//go:build unix

package store

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestReconChunkedResumeTakeoverAndReplay(t *testing.T) {
	s, o := fixture(t)
	a, p, id := reconOriginal(t, 1201)
	l := reconLease(t, s, p, id)
	// Abort exactly at the start of the second chunk, after one committed chunk.
	e := s.write(bg, func(c *sql.Conn) error {
		_, e := c.ExecContext(bg, "CREATE TRIGGER interrupt_chunk BEFORE INSERT ON ref_source_fact WHEN NEW.row_no=501 BEGIN SELECT RAISE(ABORT,'interrupted chunk'); END")
		return e
	})
	if e != nil {
		t.Fatal(e)
	}
	if _, e = s.ImportReconChunksSynthetic(bg, a, p, id, l, 0); e == nil {
		t.Fatal("interruption not injected")
	}
	if count(t, s, "ref_source_fact") != 500 || count(t, s, "ref_source_chunk") != 1 || count(t, s, "ref_source_head") != 0 {
		t.Fatal("partial chunk or early publication")
	}
	if _, e = s.ReconSnapshot(bg, id); !errors.Is(e, ErrNotFound) {
		t.Fatal("staging visible", e)
	}
	if e = s.Close(); e != nil {
		t.Fatal(e)
	}
	s, e = Open(bg, o)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	s.now = func() time.Time { return time.Unix(l.Until, 0) }
	if e = s.write(bg, func(c *sql.Conn) error { _, e := c.ExecContext(bg, "DROP TRIGGER interrupt_chunk"); return e }); e != nil {
		t.Fatal(e)
	}
	next, e := s.Claim(bg, "replacement")
	if e != nil {
		t.Fatal(e)
	}
	if _, e = s.ImportReconChunksSynthetic(bg, a, p, id, l, 0); !errors.Is(e, ErrConflict) {
		t.Fatal("stale owner wrote", e)
	}
	if _, e = s.ImportReconChunksSynthetic(bg, a, p, id, next, 1); !errors.Is(e, ErrConflict) {
		t.Fatal("changed resume revision", e)
	}
	out, e := s.ImportReconChunksSynthetic(bg, a, p, id, next, 0)
	if e != nil || out.Replayed {
		t.Fatal(out, e)
	}
	got, e := s.ReconSnapshot(bg, id)
	if e != nil {
		t.Fatal(e)
	}
	_, original, e := a.Read(bg, id)
	if e != nil || !reflect.DeepEqual(got, original) {
		t.Fatal("reconstruction changed original", e)
	}
	if count(t, s, "ref_source_fact") != 1201 || count(t, s, "ref_source_chunk") != 3 {
		t.Fatal("duplicated on resume")
	}
	out, e = s.ImportReconChunksSynthetic(bg, a, p, id, next, 0)
	if e != nil || !out.Replayed {
		t.Fatal("replay", e, out)
	}
	if e = s.write(bg, func(c *sql.Conn) error {
		_, e := c.ExecContext(bg, "INSERT INTO ref_source_fact VALUES(?,1202,12,'x','usage',1,0,'unknown','{}')", id)
		return e
	}); e == nil {
		t.Fatal("accepted facts grew")
	}
}

func TestReconChunksFinalPublicationRollback(t *testing.T) {
	for _, table := range []string{"ref_source_acceptance", "ref_source_head", "ref_job", "ref_audit", "ref_dedup"} {
		t.Run(table, func(t *testing.T) {
			s, _ := fixture(t)
			a, p, id := reconOriginal(t, 501)
			l := reconLease(t, s, p, id)
			event := "INSERT"
			if table == "ref_job" {
				event = "UPDATE"
			}
			query := "CREATE TRIGGER fail_publication BEFORE " + event + " ON " + table
			if table == "ref_job" {
				query += " WHEN NEW.state='accepted'"
			}
			query += " BEGIN SELECT RAISE(ABORT,'publication fault'); END"
			if e := s.write(bg, func(c *sql.Conn) error {
				_, e := c.ExecContext(bg, query)
				return e
			}); e != nil {
				t.Fatal(e)
			}
			if _, e := s.ImportReconChunksSynthetic(bg, a, p, id, l, 0); e == nil {
				t.Fatal("fault missed")
			}
			if count(t, s, "ref_source_acceptance") != 0 {
				t.Fatal("partial acceptance")
			}
			if _, e := s.ReconSnapshot(bg, id); !errors.Is(e, ErrNotFound) {
				t.Fatal(e)
			}
			if count(t, s, "ref_source_head") != 0 || count(t, s, "ref_source_chunk") != 2 {
				t.Fatal("publication not atomic")
			}
			if e := s.write(bg, func(c *sql.Conn) error { _, e := c.ExecContext(bg, "DROP TRIGGER fail_publication"); return e }); e != nil {
				t.Fatal(e)
			}
			if _, e := s.ImportReconChunksSynthetic(bg, a, p, id, l, 0); e != nil {
				t.Fatal("same job cannot recover", e)
			}
		})
	}
}

func TestVersionTenSnapshotSurvivesStagingUpgrade(t *testing.T) {
	o := versionOne(t)
	db, e := openDB(bg, filepath.Join(o.Directory, "referral.sqlite"), false)
	if e != nil {
		t.Fatal(e)
	}
	c, e := db.Conn(bg)
	if e != nil {
		t.Fatal(e)
	}
	for i, script := range migrationScripts()[1:10] {
		if e = upgradeStep(bg, c, i+2, script, Identity{DatabaseID: o.DatabaseID}, o.Environment); e != nil {
			t.Fatal(e)
		}
	}
	id := strings.Repeat("a", 64)
	for _, q := range []string{
		"INSERT INTO ref_source_batch VALUES('" + id + "','main','e1','2026-11','fixed-close',2,'" + id + "','','" + id + "','{}','{}',1,1)",
		"INSERT INTO ref_source_fact VALUES('" + id + "',1,1,'one','usage',1000000,500000,'agreed_allocation','{}')",
		"INSERT INTO ref_source_head VALUES('main','e1','2026-11','fixed-close','" + id + "',1)",
	} {
		if _, e = c.ExecContext(bg, q); e != nil {
			t.Fatal(e)
		}
	}
	_ = c.Close()
	_ = db.Close()
	result, e := Upgrade(bg, o, filepath.Join(t.TempDir(), "backup"))
	if e != nil || result.FromVersion != 10 || result.ToVersion != SchemaVersion {
		t.Fatal(result, e)
	}
	s, e := Open(bg, o)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	for _, table := range []string{"ref_source_batch", "ref_source_fact", "ref_source_head", "ref_source_acceptance"} {
		if count(t, s, table) != 1 {
			t.Fatal(table)
		}
	}
}

func TestReconSmallPathCannotAcceptUnfinishedChunks(t *testing.T) {
	s, _ := fixture(t)
	a, p, id := reconOriginal(t, 3)
	l := reconLease(t, s, p, id)
	if e := s.write(bg, func(c *sql.Conn) error {
		_, e := c.ExecContext(bg, "CREATE TRIGGER pause_rows BEFORE INSERT ON ref_source_fact BEGIN SELECT RAISE(ABORT,'pause'); END")
		return e
	}); e != nil {
		t.Fatal(e)
	}
	if _, e := s.ImportReconChunksSynthetic(bg, a, p, id, l, 0); e == nil {
		t.Fatal("not interrupted")
	}
	if e := s.write(bg, func(c *sql.Conn) error { _, e := c.ExecContext(bg, "DROP TRIGGER pause_rows"); return e }); e != nil {
		t.Fatal(e)
	}
	if _, e := s.ImportReconSynthetic(bg, a, p, id, l, 0); !errors.Is(e, ErrConflict) {
		t.Fatal("partial batch accepted", e)
	}
	if _, e := s.ReconSnapshot(bg, id); !errors.Is(e, ErrNotFound) {
		t.Fatal("partial visible", e)
	}
	if _, e := s.ImportReconChunksSynthetic(bg, a, p, id, l, 0); e != nil {
		t.Fatal(e)
	}
	if count(t, s, "ref_source_fact") != 3 {
		t.Fatal("rows lost")
	}
}

func TestReconGuardRechecksBeforeEachWriteAndFinal(t *testing.T) {
	for _, reject := range []int{1, 3, 4} {
		t.Run(strconv.Itoa(reject), func(t *testing.T) {
			s, _ := fixture(t)
			a, p, id := reconOriginal(t, 501)
			l := reconLease(t, s, p, id)
			calls := 0
			authorize := func(context.Context) (func(*sql.Conn) error, error) {
				calls++
				if calls == reject {
					return nil, errors.New("permission withdrawn")
				}
				return func(*sql.Conn) error { return nil }, nil
			}
			if _, e := s.ImportReconGuardedSynthetic(bg, a, p, id, l, 0, authorize); e == nil {
				t.Fatal("withdrawal ignored")
			}
			if calls != reject || count(t, s, "ref_source_acceptance") != 0 || count(t, s, "ref_source_head") != 0 {
				t.Fatal("partial publication")
			}
			if _, e := s.ReconSnapshot(bg, id); !errors.Is(e, ErrNotFound) {
				t.Fatal("revoked data visible")
			}
		})
	}
}
