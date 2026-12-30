//go:build unix

package store

import (
	"bytes"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source/recon"
)

func reconOriginal(t *testing.T, n int) (*recon.Archive, recon.Permit, string) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "archive")
	if e := os.Mkdir(dir, 0700); e != nil {
		t.Fatal(e)
	}
	a, e := recon.OpenArchive(dir)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { _ = a.Close() })
	data := "customer_id,customer,user_id,sales_group,upstream,channel_id,revenue_cny,cost_cny,cost_kind,source,estimate_reason\n"
	for i := 0; i < n; i++ {
		data += "one,客户一," + strconv.Itoa(i+1) + ",g,source,1,1.000000,0.500000,agreed_allocation,usage,\n"
	}
	h := sha256.Sum256([]byte(data))
	p := recon.Permit{SiteID: "fixture", SourceEpoch: "e1", NamespaceProof: "test only", Month: "2026-11", ProducerBuild: "fixture", ManifestSHA256: strings.Repeat("a", 64), Sequence: 2, FactsSHA256: hex.EncodeToString(h[:])}
	r, _, e := a.Receive(bg, p, recon.Artifact{Body: bytes.NewBufferString(data), Header: http.Header{"Content-Type": {"text/csv"}, "X-Recon-Close-Seq": {"2"}, "X-Recon-Facts-Sha256": {p.FactsSHA256}}}, nil)
	if e != nil {
		t.Fatal(e)
	}
	return a, p, r.ID
}
func reconLease(t *testing.T, s *Store, p recon.Permit, id string) Lease {
	t.Helper()
	if _, e := s.Enqueue(bg, "worker", "enqueue", "synthetic", ReconJobInput(p, id)); e != nil {
		t.Fatal(e)
	}
	l, e := s.Claim(bg, "worker")
	if e != nil {
		t.Fatal(e)
	}
	return l
}
func TestReconAtomicSnapshotReplayReopen(t *testing.T) {
	s, o := fixture(t)
	a, p, id := reconOriginal(t, 3)
	l := reconLease(t, s, p, id)
	if _, e := s.ReconSnapshot(bg, id); !errors.Is(e, ErrNotFound) {
		t.Fatal(e)
	}
	out, e := s.ImportReconSynthetic(bg, a, p, id, l, 0)
	if e != nil || out.Replayed || out.Resource != id {
		t.Fatal(out, e)
	}
	first, e := s.ReconSnapshot(bg, id)
	if e != nil || len(first.Rows) != 3 || first.Users[0].Revenue != 1000000 {
		t.Fatal(e, first)
	}
	out, e = s.ImportReconSynthetic(bg, a, p, id, l, 0)
	if e != nil || !out.Replayed || count(t, s, "ref_source_fact") != 3 || count(t, s, "ref_source_head") != 1 {
		t.Fatal(out, e)
	}
	if e = s.Close(); e != nil {
		t.Fatal(e)
	}
	s, e = Open(bg, o)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	again, e := s.ReconSnapshot(bg, id)
	if e != nil || !reflect.DeepEqual(first, again) {
		t.Fatal(e)
	}
	for _, table := range []string{"ref_source_batch", "ref_source_fact"} {
		if e := s.write(bg, func(c *sql.Conn) error { _, e := c.ExecContext(bg, "DELETE FROM "+table); return e }); e == nil {
			t.Fatal("mutable original", table)
		}
	}
}
func TestReconLeaseScopeCapacityAndCAS(t *testing.T) {
	for _, name := range []string{"capacity", "expired", "owner", "fence", "recovery", "scope", "revision", "real"} {
		t.Run(name, func(t *testing.T) {
			s, _ := fixture(t)
			n := 2
			if name == "capacity" {
				n = 501
			}
			a, p, id := reconOriginal(t, n)
			l := reconLease(t, s, p, id)
			rev := int64(0)
			switch name {
			case "expired":
				s.now = func() time.Time { return time.Unix(l.Until, 0) }
			case "owner":
				l.Owner = "another"
			case "fence":
				l.Fence++
			case "recovery":
				l.RecoveryID = strings.Repeat("b", 32)
			case "scope":
				p.SourceEpoch = "another"
			case "revision":
				rev = 1
			case "real":
				s.id.Environment = "real"
			}
			if _, e := s.ImportReconSynthetic(bg, a, p, id, l, rev); e == nil {
				t.Fatal("invalid input accepted")
			}
			if count(t, s, "ref_source_batch") != 0 || count(t, s, "ref_source_fact") != 0 || count(t, s, "ref_source_head") != 0 {
				t.Fatal("partial write")
			}
		})
	}
}

func TestReconCapacityBoundaryAndFixedConflict(t *testing.T) {
	s, _ := fixture(t)
	a, p, id := reconOriginal(t, 500)
	l := reconLease(t, s, p, id)
	if _, e := s.ImportReconSynthetic(bg, a, p, id, l, 0); e != nil {
		t.Fatal(e)
	}
	other, q, next := reconOriginal(t, 2)
	if _, e := s.Enqueue(bg, "worker", "different", "different original", ReconJobInput(q, next)); e != nil {
		t.Fatal(e)
	}
	lease, e := s.Claim(bg, "worker")
	if e != nil {
		t.Fatal(e)
	}
	if _, e = s.ImportReconSynthetic(bg, other, q, next, lease, 1); !errors.Is(e, ErrConflict) {
		t.Fatal("same fixed version overwritten", e)
	}
	if count(t, s, "ref_source_fact") != 500 || count(t, s, "ref_source_batch") != 1 {
		t.Fatal("conflict changed published batch")
	}
}
func TestVersionNineReconMigrationPreservesExistingJob(t *testing.T) {
	o := versionOne(t)
	db, e := openDB(bg, filepath.Join(o.Directory, "referral.sqlite"), false)
	if e != nil {
		t.Fatal(e)
	}
	c, e := db.Conn(bg)
	if e != nil {
		t.Fatal(e)
	}
	for i, script := range migrationScripts()[1:9] {
		if e = upgradeStep(bg, c, i+2, script, Identity{DatabaseID: o.DatabaseID}, o.Environment); e != nil {
			t.Fatal(e)
		}
	}
	_, e = c.ExecContext(bg, "INSERT INTO ref_job(id,action,scope,input_digest,state,created_at) VALUES(?,'old.action','scope',?,'ready',1)", strings.Repeat("c", 32), strings.Repeat("d", 64))
	if e != nil {
		t.Fatal(e)
	}
	_ = c.Close()
	_ = db.Close()
	r, e := Upgrade(bg, o, filepath.Join(t.TempDir(), "backup"))
	if e != nil || r.FromVersion != 9 || r.ToVersion != SchemaVersion {
		t.Fatal(r, e)
	}
	s, e := Open(bg, o)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	if count(t, s, "ref_job") != 1 || count(t, s, "ref_source_batch") != 0 {
		t.Fatal("upgrade changed old data")
	}
}
func TestReconAllWritesRollback(t *testing.T) {
	for _, table := range []string{"ref_source_batch", "ref_source_fact", "ref_source_head", "ref_job", "ref_audit", "ref_dedup"} {
		t.Run(table, func(t *testing.T) {
			s, _ := fixture(t)
			a, p, id := reconOriginal(t, 2)
			l := reconLease(t, s, p, id)
			audits, dedups := count(t, s, "ref_audit"), count(t, s, "ref_dedup")
			event := "INSERT"
			if table == "ref_job" {
				event = "UPDATE"
			}
			if e := s.write(bg, func(c *sql.Conn) error {
				_, e := c.ExecContext(bg, "CREATE TRIGGER injected_failure BEFORE "+event+" ON "+table+" BEGIN SELECT RAISE(ABORT,'synthetic'); END")
				return e
			}); e != nil {
				t.Fatal(e)
			}
			if _, e := s.ImportReconSynthetic(bg, a, p, id, l, 0); e == nil {
				t.Fatal("fault not raised")
			}
			if count(t, s, "ref_source_batch") != 0 || count(t, s, "ref_source_fact") != 0 || count(t, s, "ref_source_head") != 0 || count(t, s, "ref_audit") != audits || count(t, s, "ref_dedup") != dedups {
				t.Fatal("not atomic")
			}
			if e := s.Read(bg, func(tx *sql.Tx) error {
				var state string
				e := tx.QueryRow("SELECT state FROM ref_job WHERE id=?", l.ID).Scan(&state)
				if state != "running" {
					t.Error(state)
				}
				return e
			}); e != nil {
				t.Fatal(e)
			}
			if e := s.write(bg, func(c *sql.Conn) error { _, e := c.ExecContext(bg, "DROP TRIGGER injected_failure"); return e }); e != nil {
				t.Fatal(e)
			}
			if _, e := s.ImportReconSynthetic(bg, a, p, id, l, 0); e != nil {
				t.Fatal("same job cannot recover", e)
			}
		})
	}
}
