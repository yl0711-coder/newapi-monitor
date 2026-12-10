package monitor

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
)

func TestLogChainPendingProviderSupplementBudget(t *testing.T) {
	for _, tc := range []struct {
		name      string
		refCount  int
		witnesses int
		fits      bool
	}{
		{"trim_context", 32, 2, true},
		{"witnesses_only", 2, 2, false},
		{"legacy_full_reference_list", 32, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "publication.sqlite")
			open := func() (*gorm.DB, func()) {
				t.Helper()
				db, err := gorm.Open(sqlite.Open(path), &gorm.Config{})
				if err != nil {
					t.Fatal(err)
				}
				pool, err := db.DB()
				if err != nil {
					t.Fatal(err)
				}
				return db, func() {
					if err := pool.Close(); err != nil {
						t.Error(err)
					}
				}
			}
			old := logChainSavedDiagnosis{Diagnosis: &LogChainDiagnosis{Conflict: true, Variables: map[string]string{}},
				Protocol: &LogChainProtocolFacts{Conflict: true}, Conflict: true, Version: "original", ConflictRefCount: tc.witnesses}
			for i := 1; i <= tc.refCount; i++ {
				old.EvidenceRefs = append(old.EvidenceRefs, fmt.Sprintf("%064x", i))
			}
			for i := 0; ; i++ {
				b, err := json.Marshal(old)
				if err != nil {
					t.Fatal(err)
				}
				if len(b) >= 8090 {
					break
				}
				old.Diagnosis.Variables[fmt.Sprint(i)] = strings.Repeat("x", min(150, 8090-len(b)))
			}
			body, err := old.publicationBody(false)
			if err != nil {
				t.Fatal(err)
			}
			head := logChainDiagnosticPublication{Reference: "row", Body: body, EvaluatedAt: 12, ExpiresAt: 3600}
			scope := fmt.Sprintf("%064x", 101)
			proof := logChainProviderProof{Digest: fmt.Sprintf("%064x", 102), Ref: fmt.Sprintf("%064x", 103)}
			r := LogChainRow{DiagnosticVersion: old.Version, diagnosticObservedProviders: map[string]logChainProviderProof{scope: proof}}
			func() {
				db, closeDB := open()
				defer closeDB()
				if err := db.AutoMigrate(&head); err != nil {
					t.Fatal(err)
				}
				if err := db.Create(&head).Error; err != nil {
					t.Fatal(err)
				}
				err := db.Transaction(func(tx *gorm.DB) error { return old.supplementWorkerProviders(tx, &head, &r) })
				if tc.fits && err != nil || !tc.fits && (err == nil || !strings.Contains(err.Error(), "budget")) {
					t.Fatal("unexpected supplement result", err)
				}
			}()
			db, closeDB := open()
			defer closeDB()
			var stored logChainDiagnosticPublication
			if err := db.First(&stored, "reference=?", head.Reference).Error; err != nil {
				t.Fatal(err)
			}
			if !tc.fits {
				if stored.Body != body || stored.EvaluatedAt != head.EvaluatedAt || stored.ExpiresAt != head.ExpiresAt {
					t.Fatal("a supplement that cannot fit must leave the published head intact")
				}
				return
			}
			var p logChainSavedDiagnosis
			if err := json.Unmarshal([]byte(stored.Body), &p); err != nil {
				t.Fatal(err)
			}
			if p.Version != r.DiagnosticVersion || !p.Conflict || p.restorableWorkerProviders()[scope] != proof ||
				len(stored.Body) > 8192 || len(p.EvidenceRefs) >= 32 ||
				!slices.Contains(p.conflictWitnessRefs(), fmt.Sprintf("%064x", 1)) || !slices.Contains(p.conflictWitnessRefs(), fmt.Sprintf("%064x", 2)) {
				t.Fatal("trimming context lost a conflict witness or changed the verdict")
			}
		})
	}
}
