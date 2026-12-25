package store

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"time"
	"unicode/utf8"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source/recon"
)

// SourceBinding is an independently approved identity assertion. The offline
// operator verifies its evidence; neither a domain nor this code proves history.
// It grants no staff, organization, commission or disclosure permission.
type SourceBinding struct {
	Schema, DatabaseID, RecoveryID, SiteID, SourceEpoch    string
	NamespaceProof, LocatorSHA256, EvidenceRef, ApprovedBy string
	HistoryFrom, HistoryUntil                              int64
}

// ImportAdmission pins one INTERNAL daily import to one existing person/agency,
// recovery incarnation, source, raw receipt and expected source-head revision.
// It is never constructed by an HTTP caller or interpreted as portal consent.
type ImportAdmission struct {
	Schema, DatabaseID, RecoveryID, BindingID   string
	AgencyID, PersonID, ApprovalRef, ApprovedBy string
	ReceiptID, EvidenceSHA256                   string
	Permit                                      recon.Permit
	ExpectedRevision, ValidFrom, ValidUntil     int64
	Kind                                        string `json:",omitempty"` // empty means the original daily contract.
}

// ImportCatalog names only previously installed consents and a private archive.
// All operational scope is derived from those immutable database records.
type ImportCatalog struct {
	Schema, DatabaseID, RecoveryID, ArchiveDirectory string
	Entries                                          []ImportCatalogEntry
}

// ImportCatalogEntry is a startup reference, never an HTTP request object.
type ImportCatalogEntry struct{ Ref, AdmissionID string }

func loadAdmissionManifest(path, expected string, into any) error {
	if !filepath.IsAbs(path) || !validDigest(expected) {
		return ErrInvalid
	}
	f, err := privateFile(path, os.O_RDONLY)
	if err != nil {
		return err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, 65537))
	if err != nil || len(b) > 65536 || !utf8.Valid(b) || digest(string(b)) != expected {
		return ErrInvalid
	}
	d := json.NewDecoder(bytes.NewReader(b))
	if uniqueBootstrapJSON(d, 0) != nil {
		return ErrInvalid
	}
	if _, err = d.Token(); !errors.Is(err, io.EOF) {
		return ErrInvalid
	}
	d = json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if d.Decode(into) != nil {
		return ErrInvalid
	}
	return nil
}

// LoadSourceBinding verifies a private manifest against an independent raw pin.
func LoadSourceBinding(path, expected string) (SourceBinding, error) {
	var v SourceBinding
	err := loadAdmissionManifest(path, expected, &v)
	return v, err
}

// LoadImportAdmission verifies separate internal adoption approval, not a grant.
func LoadImportAdmission(path, expected string) (ImportAdmission, error) {
	var v ImportAdmission
	err := loadAdmissionManifest(path, expected, &v)
	return v, err
}

// LoadImportCatalog verifies the explicitly selected, pinned startup catalog.
func LoadImportCatalog(path, expected string) (ImportCatalog, error) {
	var v ImportCatalog
	err := loadAdmissionManifest(path, expected, &v)
	return v, err
}
func (v SourceBinding) valid() bool {
	return v.Schema == "referral-source-binding/1" && validID(v.DatabaseID) && validID(v.RecoveryID) &&
		(ident.Subject{SiteID: v.SiteID, SourceEpoch: v.SourceEpoch, UserID: 1}).Valid() && validText(v.NamespaceProof, 160) &&
		validDigest(v.LocatorSHA256) && validText(v.EvidenceRef, 160) && validText(v.ApprovedBy, 160) &&
		v.HistoryFrom > 0 && v.HistoryUntil > v.HistoryFrom && v.HistoryUntil <= 253402300799
}
func admissionBounds(p recon.Permit) (int64, int64, error) {
	month, err := time.Parse("2006-01", p.Month)
	if err != nil || month.Format("2006-01") != p.Month || month.Year() < 2000 || month.Year() > 9999 ||
		!(ident.Subject{SiteID: p.SiteID, SourceEpoch: p.SourceEpoch, UserID: 1}).Valid() || !validText(p.NamespaceProof, 160) ||
		!validText(p.ProducerBuild, 160) || !validDigest(p.ManifestSHA256) || !validDigest(p.FactsSHA256) || p.Sequence < 0 {
		return 0, 0, ErrInvalid
	}
	from := time.Date(month.Year(), month.Month(), 1, 0, 0, 0, 0, time.FixedZone("CST", 8*3600))
	return from.Unix(), from.AddDate(0, 1, 0).Unix(), nil
}
func (v ImportAdmission) valid() bool {
	_, _, err := admissionBounds(v.Permit)
	evidenceOK := validDigest(v.EvidenceSHA256)
	if v.Kind == "monthly" && v.Permit.Sequence > 0 {
		evidenceOK = v.EvidenceSHA256 == ""
	}
	return err == nil && (v.Kind == "monthly" || (v.Kind == "" || v.Kind == "daily") && v.Permit.Sequence == 0) && v.Schema == "referral-import-admission/1" && validID(v.DatabaseID) && validID(v.RecoveryID) &&
		validDigest(v.BindingID) && validID(v.AgencyID) && validText(v.PersonID, 160) && validText(v.ApprovalRef, 160) &&
		validText(v.ApprovedBy, 160) && v.ApprovedBy != v.PersonID && validDigest(v.ReceiptID) && evidenceOK &&
		v.ExpectedRevision >= 0 && v.ExpectedRevision < 9223372036854775807 && v.ValidFrom > 0 && v.ValidUntil > v.ValidFrom && v.ValidUntil <= 253402300799
}

// RegisterSourceBinding is an explicit OFFLINE operator primitive, following
// the existing commissioning/recovery CLI model. Opening the runtime never
// calls it. The source identity is immutable even after revocation or restore.
func (s *Store) RegisterSourceBinding(ctx context.Context, actor, key, reason string, in SourceBinding) (Outcome, error) {
	if s.id.Environment != "real" || !in.valid() || in.DatabaseID != s.id.DatabaseID {
		return Outcome{}, ErrInvalid
	}
	raw, _ := json.Marshal(in)
	id := digest(string(raw))
	return s.executeChecked(ctx, Command{actor, "source.register", key, id, reason}, false, func(c *sql.Conn) error {
		r, err := activeRecovery(ctx, c)
		if err != nil {
			return err
		}
		if r.Incarnation != in.RecoveryID {
			return ErrConflict
		}
		var revoked int
		if err = c.QueryRowContext(ctx, "SELECT count(*) FROM ref_source_binding_revocation WHERE binding_id=?", id).Scan(&revoked); err != nil {
			return err
		}
		if revoked != 0 {
			return ident.ErrForbidden
		}
		return nil
	}, func(c *sql.Conn) (string, error) {
		var existing string
		err := c.QueryRowContext(ctx, "SELECT id FROM ref_source_binding WHERE site_id=? AND source_epoch=?", in.SiteID, in.SourceEpoch).Scan(&existing)
		if err == nil {
			if existing != id {
				return "", ErrConflict
			}
			return id, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return "", err
		}
		_, err = c.ExecContext(ctx, "INSERT INTO ref_source_binding VALUES(?,?,?,?,?,?)", id, in.SiteID, in.SourceEpoch, string(raw), id, s.now().Unix())
		return id, err
	})
}

func readSourceBinding(ctx context.Context, q queryer, id string) (SourceBinding, error) {
	var v SourceBinding
	var raw, hash, site, epoch string
	err := q.QueryRowContext(ctx, "SELECT payload,payload_digest,site_id,source_epoch FROM ref_source_binding WHERE id=?", id).Scan(&raw, &hash, &site, &epoch)
	if errors.Is(err, sql.ErrNoRows) {
		return v, ErrNotFound
	}
	if err != nil {
		return v, err
	}
	if digest(raw) != id || hash != id || json.Unmarshal([]byte(raw), &v) != nil || !v.valid() || v.SiteID != site || v.SourceEpoch != epoch {
		return v, ErrSchema
	}
	var n int
	err = q.QueryRowContext(ctx, "SELECT count(*) FROM ref_source_binding_revocation WHERE binding_id=?", id).Scan(&n)
	if err == nil && n != 0 {
		err = ident.ErrForbidden
	}
	return v, err
}
func (s *Store) checkImportAdmission(ctx context.Context, q queryer, id string) (ImportAdmission, error) {
	var v ImportAdmission
	var raw, hash, binding, agency, approval string
	err := q.QueryRowContext(ctx, "SELECT payload,payload_digest,binding_id,agency_id,approval_ref FROM ref_import_admission WHERE id=?", id).Scan(&raw, &hash, &binding, &agency, &approval)
	if errors.Is(err, sql.ErrNoRows) {
		return v, ErrNotFound
	}
	if err != nil {
		return v, err
	}
	if digest(raw) != id || hash != id || json.Unmarshal([]byte(raw), &v) != nil || !v.valid() || v.BindingID != binding || v.AgencyID != agency || v.ApprovalRef != approval {
		return v, ErrSchema
	}
	if s.id.Environment != "real" || v.DatabaseID != s.id.DatabaseID {
		return v, ErrIdentity
	}
	b, err := readSourceBinding(ctx, q, v.BindingID)
	if err != nil {
		return v, err
	}
	from, to, err := admissionBounds(v.Permit)
	if err != nil || b.DatabaseID != v.DatabaseID || b.SiteID != v.Permit.SiteID || b.SourceEpoch != v.Permit.SourceEpoch || b.NamespaceProof != v.Permit.NamespaceProof || from < b.HistoryFrom || to > b.HistoryUntil {
		return v, ErrIdentity
	}
	r, err := activeRecovery(ctx, q)
	if err != nil {
		return v, err
	}
	if r.Incarnation != v.RecoveryID || s.now().Unix() < v.ValidFrom || s.now().Unix() >= v.ValidUntil || time.Now().Unix() < v.ValidFrom || time.Now().Unix() >= v.ValidUntil {
		return v, ident.ErrForbidden
	}
	var n int
	err = q.QueryRowContext(ctx, "SELECT count(*) FROM ref_import_admission_revocation WHERE admission_id=?", id).Scan(&n)
	if err == nil && n != 0 {
		err = ident.ErrForbidden
	}
	return v, err
}

func (s *Store) ImportAdmission(ctx context.Context, id string) (ImportAdmission, error) {
	if !validDigest(id) {
		return ImportAdmission{}, ErrInvalid
	}
	var out ImportAdmission
	err := s.Read(ctx, func(tx *sql.Tx) error { var err error; out, err = s.checkImportAdmission(ctx, tx, id); return err })
	return out, err
}

// ImportAdmissionInSnapshot is an INTERNAL composition port for the trusted
// runtime to recheck consent in its existing authorization transaction.
func (s *Store) ImportAdmissionInSnapshot(ctx context.Context, q queryer, id string) (ImportAdmission, error) {
	if !validDigest(id) {
		return ImportAdmission{}, ErrInvalid
	}
	return s.checkImportAdmission(ctx, q, id)
}

// InstallImportAdmission records separately approved internal adoption only.
// Personnel authorization is revalidated by the runner for every later write.
func (s *Store) InstallImportAdmission(ctx context.Context, actor, key, reason string, in ImportAdmission) (Outcome, error) {
	if s.id.Environment != "real" || !in.valid() || in.DatabaseID != s.id.DatabaseID {
		return Outcome{}, ErrInvalid
	}
	raw, _ := json.Marshal(in)
	id := digest(string(raw))
	return s.executeChecked(ctx, Command{actor, "source.admit", key, id, reason}, false, func(c *sql.Conn) error {
		b, err := readSourceBinding(ctx, c, in.BindingID)
		if err != nil {
			return err
		}
		from, to, err := admissionBounds(in.Permit)
		if err != nil || b.DatabaseID != in.DatabaseID || b.SiteID != in.Permit.SiteID || b.SourceEpoch != in.Permit.SourceEpoch || b.NamespaceProof != in.Permit.NamespaceProof || from < b.HistoryFrom || to > b.HistoryUntil {
			return ErrIdentity
		}
		r, err := activeRecovery(ctx, c)
		if err != nil {
			return err
		}
		if r.Incarnation != in.RecoveryID || in.ValidUntil <= s.now().Unix() || in.ValidUntil <= time.Now().Unix() {
			return ErrConflict
		}
		var revoked int
		if err = c.QueryRowContext(ctx, "SELECT count(*) FROM ref_import_admission_revocation WHERE admission_id=?", id).Scan(&revoked); err != nil {
			return err
		}
		if revoked != 0 {
			return ident.ErrForbidden
		}
		return nil
	}, func(c *sql.Conn) (string, error) {
		var old string
		err := c.QueryRowContext(ctx, "SELECT id FROM ref_import_admission WHERE approval_ref=?", in.ApprovalRef).Scan(&old)
		if err == nil {
			if old != id {
				return "", ErrConflict
			}
			return id, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return "", err
		}
		_, err = c.ExecContext(ctx, "INSERT INTO ref_import_admission VALUES(?,?,?,?,?,?,?)", id, in.BindingID, in.AgencyID, in.ApprovalRef, string(raw), id, s.now().Unix())
		return id, err
	})
}

// RevokeSourceAdmission is offline-only and irreversible. source=true revokes
// the whole binding; otherwise it revokes one import. Old dedup cannot revive it.
func (s *Store) RevokeSourceAdmission(ctx context.Context, actor, key, reason, id, evidence string, source bool) (Outcome, error) {
	if s.id.Environment != "real" || !validDigest(id) || !validText(evidence, 160) {
		return Outcome{}, ErrInvalid
	}
	table, col, action := "ref_import_admission_revocation", "admission_id", "source.admission.revoke"
	if source {
		table, col, action = "ref_source_binding_revocation", "binding_id", "source.binding.revoke"
	}
	b, _ := json.Marshal(struct{ ID, Evidence string }{id, evidence})
	return s.Execute(ctx, Command{actor, action, key, digest(string(b)), reason}, func(c *sql.Conn) (string, error) {
		var old string
		err := c.QueryRowContext(ctx, "SELECT evidence_ref FROM "+table+" WHERE "+col+"=?", id).Scan(&old)
		if err == nil {
			if old != evidence {
				return "", ErrConflict
			}
			return id, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return "", err
		}
		_, err = c.ExecContext(ctx, "INSERT INTO "+table+" VALUES(?,?,?)", id, evidence, s.now().Unix())
		return id, err
	})
}
