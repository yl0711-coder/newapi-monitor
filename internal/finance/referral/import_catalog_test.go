//go:build unix

package referral

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source/recon"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
)

type importDriver struct{ version *atomic.Int64 }
type importConn struct{ importDriver }
type importRows struct {
	id, version int64
	done        bool
}
type importTx struct{}

var importDriverID atomic.Int64

func (d importDriver) Open(string) (driver.Conn, error) { return importConn{d}, nil }
func (importConn) Prepare(string) (driver.Stmt, error)  { return nil, errors.New("unsupported") }
func (importConn) Close() error                         { return nil }
func (importConn) Begin() (driver.Tx, error) {
	return nil, errors.New("unexpected non-qualified transaction")
}
func (importConn) BeginTx(_ context.Context, o driver.TxOptions) (driver.Tx, error) {
	if !o.ReadOnly || o.Isolation != driver.IsolationLevel(sql.LevelReadCommitted) {
		return nil, errors.New("wrong qualification")
	}
	return importTx{}, nil
}
func (importTx) Commit() error   { return nil }
func (importTx) Rollback() error { return nil }
func (c importConn) QueryContext(_ context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	if !strings.Contains(q, "@@read_only,@@autocommit") || len(args) != 1 {
		return nil, errors.New("unexpected query")
	}
	id, ok := args[0].Value.(int64)
	if !ok {
		return nil, errors.New("wrong user key")
	}
	return &importRows{id: id, version: c.version.Load()}, nil
}
func (*importRows) Columns() []string {
	return []string{"id", "role", "status", "auth_version", "read_only", "autocommit"}
}
func (*importRows) Close() error { return nil }
func (r *importRows) Next(v []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	copy(v, []driver.Value{r.id, int64(100), int64(1), r.version, int64(0), int64(1)})
	return nil
}
func hashImport(b []byte) string { h := sha256.Sum256(b); return hex.EncodeToString(h[:]) }

func realImportRuntime(t *testing.T) (*Runtime, store.ImportCatalog, string, *atomic.Int64) {
	t.Helper()
	return realImportRuntimeKind(t, "daily")
}

func realImportRuntimeKind(t *testing.T, kind string) (*Runtime, store.ImportCatalog, string, *atomic.Int64) {
	t.Helper()
	ctx := t.Context()
	o := store.Options{Directory: filepath.Join(t.TempDir(), "real-runtime-fixture"), Environment: "real"}
	id, err := store.Initialize(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	o.DatabaseID = id.DatabaseID
	s, err := store.Open(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	agency := strings.Repeat("b", 32)
	_, err = s.Execute(ctx, store.Command{Actor: "fixture-op", Action: "fixture.agency", Key: "seed", RequestDigest: hashImport([]byte("fixture")), Reason: "synthetic fixture only"}, func(c *sql.Conn) (string, error) {
		_, err := c.ExecContext(ctx, "INSERT INTO ref_agency VALUES(?,'synthetic partner',1,1)", agency)
		return agency, err
	})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().Unix()
	_, err = s.BootstrapStaff(ctx, "fixture-op", "staff", "fixture staff", store.StaffBootstrap{ApprovalRef: "fixture-roster", ApprovedBy: "fixture-owner", Entries: []store.StaffBootstrapEntry{
		{Subject: ident.Subject{SiteID: "main", SourceEpoch: "e1", UserID: 101}, PersonID: "person-one", Capabilities: ident.Read | ident.Prepare | ident.Manage, Agencies: []string{agency}, ValidFrom: now - 60, ValidUntil: now + 3600},
		{Subject: ident.Subject{SiteID: "main", SourceEpoch: "e1", UserID: 102}, PersonID: "person-two", Capabilities: ident.Read | ident.Prepare, Agencies: []string{agency}, ValidFrom: now - 60, ValidUntil: now + 3600},
	}})
	if err != nil {
		t.Fatal(err)
	}
	fixture := os.Getenv("FINANCE_DAILY_FIXTURE")
	if fixture == "" {
		fixture = filepath.Join("source", "recon", "testdata", "daily-provider-v1.json")
	}
	raw, err := os.ReadFile(fixture)
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if json.Unmarshal(raw, &doc) != nil {
		t.Fatal("fixture")
	}
	doc["site_id"], doc["source_epoch"] = "main", "e1"
	raw, err = json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	archiveDir := filepath.Join(t.TempDir(), "archive")
	if err = os.Mkdir(archiveDir, 0700); err != nil {
		t.Fatal(err)
	}
	a, err := recon.OpenArchive(archiveDir)
	if err != nil {
		t.Fatal(err)
	}
	p := recon.Permit{SiteID: "main", SourceEpoch: "e1", NamespaceProof: "fixture-namespace-proof", Month: "2026-11", ProducerBuild: "synthetic-v1", ManifestSHA256: strings.Repeat("a", 64), FactsSHA256: doc["facts_sha256"].(string)}
	var rr recon.Receipt
	if kind == "monthly" {
		p.Sequence = 2
		rr, _, err = a.Receive(ctx, p, recon.Artifact{Body: strings.NewReader(doc["facts_csv"].(string)), Header: http.Header{"Content-Type": {"text/csv"}, "X-Recon-Close-Seq": {"2"}, "X-Recon-Facts-Sha256": {p.FactsSHA256}}}, nil)
	} else {
		rr, _, err = a.ReceiveDaily(ctx, p, hashImport(raw), recon.Artifact{Body: bytes.NewReader(raw), Header: http.Header{"Content-Type": {"application/json"}}})
	}
	if err != nil {
		t.Fatal(err)
	}
	if err = a.Close(); err != nil {
		t.Fatal(err)
	}
	recovery, err := s.Recovery(ctx)
	if err != nil {
		t.Fatal(err)
	}
	binding, err := s.RegisterSourceBinding(ctx, "fixture-op", "binding", "fixture source proof", store.SourceBinding{Schema: "referral-source-binding/1", DatabaseID: id.DatabaseID, RecoveryID: recovery.Incarnation, SiteID: p.SiteID, SourceEpoch: p.SourceEpoch, NamespaceProof: p.NamespaceProof, LocatorSHA256: hashImport([]byte("fixture-primary")), EvidenceRef: "fixture-evidence", ApprovedBy: "fixture-source-owner", HistoryFrom: 1793462400, HistoryUntil: 1796054400})
	if err != nil {
		t.Fatal(err)
	}
	admitted, err := s.InstallImportAdmission(ctx, "fixture-op", "admit", "fixture internal-only approval", store.ImportAdmission{Schema: "referral-import-admission/1", Kind: kind, DatabaseID: id.DatabaseID, RecoveryID: recovery.Incarnation, BindingID: binding.Resource, AgencyID: agency, PersonID: "person-one", ApprovalRef: "fixture-internal-approval", ApprovedBy: "fixture-business-owner", ReceiptID: rr.ID, EvidenceSHA256: rr.EvidenceSHA256, Permit: p, ValidFrom: now - 60, ValidUntil: now + 3600})
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	r, err := Open(ctx, Config{Enabled: true, Store: o})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := r.Close(); err != nil {
			t.Error(err)
		}
	})
	version := &atomic.Int64{}
	version.Store(7)
	name := fmt.Sprintf("referral-import-primary-fixture-%d", importDriverID.Add(1))
	sql.Register(name, importDriver{version: version})
	db, err := sql.Open(name, "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err = r.ConfigureStaff(&source.AuthoritySQL{DB: db, Site: "main", Epoch: "e1", Proof: "fixture-primary-proof", Synthetic: false}, "main", "e1"); err != nil {
		t.Fatal(err)
	}
	catalog := store.ImportCatalog{Schema: "referral-import-catalog/1", DatabaseID: id.DatabaseID, RecoveryID: recovery.Incarnation, ArchiveDirectory: archiveDir, Entries: []store.ImportCatalogEntry{{Ref: "approved-fixture-source", AdmissionID: admitted.Resource}}}
	manifest := filepath.Join(t.TempDir(), "catalog.json")
	raw, err = json.Marshal(catalog)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(manifest, raw, 0600); err != nil {
		t.Fatal(err)
	}
	return r, catalog, manifest, version
}

func TestApprovedMonthlyCatalogDispatchAndRevocation(t *testing.T) {
	r, catalog, path, _ := realImportRuntimeKind(t, "monthly")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = r.configureApprovedCatalog(t.Context(), path, hashImport(raw)); err != nil {
		t.Fatal(err)
	}
	staff, err := r.IssueStaff(t.Context(), store.StaffLogin{Subject: r.StaffSubject(101), SourceVersion: 7, Role: 100, MonitorToken: "monthly-monitor", MonitorExpiresAt: time.Now().Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	list, err := r.ReconImportSources(t.Context(), staff.Token, "monthly-monitor")
	if err != nil || len(list) != 1 || !list[0].CanImport || list[0].Daily || list[0].Basis != "fixed-close" {
		t.Fatal("monthly source misclassified", list, err)
	}
	out, err := r.SubmitReconImport(t.Context(), staff.Token, "monthly-monitor", staff.CSRF, "admit-month", "synthetic monthly fixture", catalog.Entries[0].Ref)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		state, err := r.ReconImportJob(t.Context(), staff.Token, "monthly-monitor", catalog.Entries[0].Ref, out.Resource)
		if err != nil {
			t.Fatal(err)
		}
		if state.State == "accepted" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("monthly worker did not accept", state)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err = r.store.Read(t.Context(), func(tx *sql.Tx) error {
		var facts, daily int
		if err := tx.QueryRow("SELECT count(*) FROM ref_source_fact").Scan(&facts); err != nil {
			return err
		}
		if err := tx.QueryRow("SELECT count(*) FROM ref_day_fact").Scan(&daily); err != nil {
			return err
		}
		if facts == 0 || daily != 0 {
			return fmt.Errorf("wrong importer: monthly=%d daily=%d", facts, daily)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err = r.store.RevokeSourceAdmission(t.Context(), "fixture-op", "withdraw-month", "synthetic monthly permission withdrawn", catalog.Entries[0].AdmissionID, "fixture-withdrawal", false); err != nil {
		t.Fatal(err)
	}
	if _, err = r.SubmitReconImport(t.Context(), staff.Token, "monthly-monitor", staff.CSRF, "admit-month", "synthetic monthly fixture", catalog.Entries[0].Ref); !errors.Is(err, store.ErrNotFound) {
		t.Fatal("monthly replay revived withdrawn source", err)
	}
}

func TestApprovedImportCatalogRealModeLifecycleAndRevocation(t *testing.T) {
	r, catalog, path, version := realImportRuntime(t)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = r.configureApprovedCatalog(t.Context(), path, hashImport(raw)); err != nil {
		t.Fatal(err)
	}
	login := func(user int64, monitor string) store.SessionDelivery {
		v, err := r.IssueStaff(t.Context(), store.StaffLogin{Subject: r.StaffSubject(user), SourceVersion: 7, Role: 100, MonitorToken: monitor, MonitorExpiresAt: time.Now().Add(time.Hour)})
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	staff := login(101, "fixture-monitor-one")
	other := login(102, "fixture-monitor-two")
	list, err := r.ReconImportSources(t.Context(), staff.Token, "fixture-monitor-one")
	if err != nil || len(list) != 1 || !list[0].CanImport || !list[0].Daily {
		t.Fatal(list, err)
	}
	list, err = r.ReconImportSources(t.Context(), other.Token, "fixture-monitor-two")
	if err != nil || len(list) != 0 {
		t.Fatal("person-specific source leaked", list, err)
	}
	out, err := r.SubmitReconImport(t.Context(), staff.Token, "fixture-monitor-one", staff.CSRF, "admit-daily", "fixture internal only", catalog.Entries[0].Ref)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		state, e := r.ReconImportJob(t.Context(), staff.Token, "fixture-monitor-one", catalog.Entries[0].Ref, out.Resource)
		if e != nil {
			t.Fatal(e)
		}
		if state.State == "accepted" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("worker incomplete", state)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if _, err = r.SubmitReconImport(t.Context(), other.Token, "fixture-monitor-two", other.CSRF, "wrong-person", "fixture must refuse", catalog.Entries[0].Ref); !errors.Is(err, store.ErrNotFound) {
		t.Fatal("source used by another person", err)
	}
	if _, err = r.CheckStaff(t.Context(), staff.Token, "fixture-monitor-one", ident.Approve); !errors.Is(err, ident.ErrForbidden) {
		t.Fatal("missing capability not denied", err)
	}
	if _, err = r.CheckStaff(t.Context(), staff.Token, "fixture-monitor-one", ident.Read); err != nil {
		t.Fatal("missing capability destroyed valid session", err)
	}
	version.Store(0)
	if _, err = r.CheckStaff(t.Context(), staff.Token, "fixture-monitor-one", ident.Read); !errors.Is(err, ident.ErrAuthorityUnavailable) {
		t.Fatal("temporary source failure not distinct", err)
	}
	version.Store(7)
	if _, err = r.CheckStaff(t.Context(), staff.Token, "fixture-monitor-one", ident.Read); err != nil {
		t.Fatal("temporary source failure destroyed valid session", err)
	}
	if _, err = r.store.RevokeSourceAdmission(t.Context(), "fixture-op", "withdraw", "fixture revoked", catalog.Entries[0].AdmissionID, "fixture-withdrawal", false); err != nil {
		t.Fatal(err)
	}
	list, err = r.ReconImportSources(t.Context(), staff.Token, "fixture-monitor-one")
	if err != nil || len(list) != 1 || list[0].CanImport {
		t.Fatal("revoked import still offered", list, err)
	}
	if _, err = r.SubmitReconImport(t.Context(), staff.Token, "fixture-monitor-one", staff.CSRF, "admit-daily", "fixture internal only", catalog.Entries[0].Ref); !errors.Is(err, store.ErrNotFound) {
		t.Fatal("replay revived revoked source", err)
	}
	version.Store(8)
	if _, err = r.CheckStaff(t.Context(), staff.Token, "fixture-monitor-one", ident.Read); err == nil {
		t.Fatal("old authority version accepted")
	}
	version.Store(7)
	if _, err = r.CheckStaff(t.Context(), staff.Token, "fixture-monitor-one", ident.Read); err == nil {
		t.Fatal("old session revived")
	}
}

func TestApprovedImportCatalogRejectsUnboundOrWrongStartup(t *testing.T) {
	for _, kind := range []string{"pin", "recovery", "database", "missing-consent", "legacy-schema", "foreign-archive", "synthetic-api"} {
		t.Run(kind, func(t *testing.T) {
			r, catalog, path, _ := realImportRuntime(t)
			switch kind {
			case "recovery":
				catalog.RecoveryID = strings.Repeat("c", 32)
			case "database":
				catalog.DatabaseID = strings.Repeat("c", 32)
			case "missing-consent":
				catalog.Entries[0].AdmissionID = strings.Repeat("d", 64)
			case "legacy-schema":
				catalog.Schema = "internal-unbound-recon-inputs/1"
			case "foreign-archive":
				catalog.ArchiveDirectory = filepath.Join(t.TempDir(), "nonexistent")
			case "synthetic-api":
				if err := r.ConfigureReconImports(nil, nil); err == nil {
					t.Fatal("synthetic entry accepted real store")
				}
				return
			}
			raw, err := json.Marshal(catalog)
			if err != nil {
				t.Fatal(err)
			}
			if err = os.WriteFile(path, raw, 0600); err != nil {
				t.Fatal(err)
			}
			pin := hashImport(raw)
			if kind == "pin" {
				pin = strings.Repeat("0", 64)
			}
			if err = r.configureApprovedCatalog(t.Context(), path, pin); err == nil || r.imports != nil || r.ownedArchive != nil {
				t.Fatal("invalid startup enabled worker", err)
			}
		})
	}
}
