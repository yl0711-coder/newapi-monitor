package monitor

import (
	"archive/zip"
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

func (f tokenMeterVendorPageFixture) setKeys(current, previous string) {
	f.m.cfg.NginxEvidenceHMACKeyID, f.m.cfg.NginxEvidenceHMACKey = current, strings.Repeat("isolated-"+current, 5)
	f.m.cfg.NginxEvidencePreviousHMACKeyID, f.m.cfg.NginxEvidencePreviousHMACKey = previous, ""
	if previous != "" {
		f.m.cfg.NginxEvidencePreviousHMACKey = strings.Repeat("isolated-"+previous, 5)
	}
}

type tokenMeterVendorPageFixture struct {
	*tokenMeterWebFixture
	receipt tokenMeterVendorRecord
	now     time.Time
}

func newTokenMeterVendorPageFixture(t *testing.T, now time.Time) tokenMeterVendorPageFixture {
	t.Helper()
	m := tokenMeterTestMonitor(t)
	at := now.Unix()/60*60 - 120
	const request = "synthetic-receipt-page-test"
	tokenMeterAddTestLog(t, m, 8001, at, 8, 100, 600000, request)
	if err := m.storeDB.Create(&FinanceChannelDomainPeriod{ChannelID: 8, FromHourTs: at/3600*3600 - 3600, Domain: "vendor.example"}).Error; err != nil {
		t.Fatal(err)
	}
	m.cfg.SessionSecret = strings.Repeat("fixture-", 6)
	m.cfg.TokenMeterExportScopesJSON = fmt.Sprintf(`[{"id":"vendor.example","source_epoch":"source-test","from":%d,"to":%d,"channel_ids":[8]}]`, at-200, at+200)
	f := &tokenMeterWebFixture{m: m, r: gin.New(), at: at, root: m.signSession("local-review", roleRoot, time.Now().Unix())}
	m.RegisterRoutes(f.r)
	f.csrf = tokenMeterDigest(m.cfg.SessionSecret, "token-csrf", f.root)
	amount := "0.017"
	r := tokenMeterVendorRecord{Kind: "supplier_debit", SourceEpoch: "source-test", LogID: "8001", OccurredAt: at, ChannelID: 8, Supplier: "vendor.example",
		Model: "text-model", SiteRequestID: request, ReceiptSHA: tokenMeterHash([]byte("wallet")), BindingSHA: tokenMeterHash([]byte("bridge")), Amount: &amount, Unit: "USD"}
	return tokenMeterVendorPageFixture{f, r, now}
}

func (f tokenMeterVendorPageFixture) readPage(t *testing.T, task string, now time.Time) {
	t.Helper()
	if _, err := f.m.scanTokenMeterPage(t.Context(), task, now, 1); err != nil {
		t.Fatal(err)
	}
}
func (f tokenMeterVendorPageFixture) current(t *testing.T) (TokenMeterFinding, tokenMeterVendorEvidence) {
	t.Helper()
	var found []TokenMeterFinding
	if err := f.m.storeDB.Where("source_epoch='source-test' AND log_id=8001 AND current=1").Find(&found).Error; err != nil || len(found) != 1 {
		t.Fatal(err, len(found))
	}
	var evidence struct {
		Vendor tokenMeterVendorEvidence `json:"vendor"`
	}
	if err := json.Unmarshal([]byte(found[0].EvidenceJSON), &evidence); err != nil {
		t.Fatal(err)
	}
	return found[0], evidence.Vendor
}
func (f tokenMeterVendorPageFixture) official() tokenMeterVendorRecord {
	r := f.receipt
	count := "12002"
	r.Kind, r.Amount, r.Unit, r.Protocol, r.InputTokens, r.ReceiptSHA = "official_count", nil, "", "messages", &count, tokenMeterHash([]byte("official"))
	return r
}

func TestTokenMeterVendorSiblingOnNextSourcePage(t *testing.T) {
	for _, expire := range []bool{false, true} {
		t.Run(fmt.Sprint("observation-expired-", expire), func(t *testing.T) {
			f := newTokenMeterVendorPageFixture(t, time.Now().Add(-8*24*time.Hour))
			// The second consumption exists in the source but will be read
			// only on the following page of the original 5-minute window.
			tokenMeterAddTestLog(t, f.m, 8002, f.at, 8, 100, 600000, f.receipt.SiteRequestID)
			f.readPage(t, "live", f.now)
			tokenMeterDrain(t, f.m, f.now)
			f.request(t, "evidence/vendor", f.root, f.csrf, f.receipt, 200)
			f.request(t, "evidence/vendor", f.root, f.csrf, f.official(), 200)
			tokenMeterDrain(t, f.m, f.now)
			if expire {
				// Complete the last comparison before capturing the revision
				// whose audit record and downloadable export we verify.
				tokenMeterDrain(t, f.m, time.Now())
			}
			first, v := f.current(t)
			t.Logf("before expiry revision=%d risk=%t", first.Revision, first.Risk)
			if v.SupplierDebit.State != "verified" || v.OfficialCount.State != "verified" {
				t.Fatal(v)
			}
			export := gin.H{"source_epoch": "source-test", "from": f.at - 1, "to": f.at + 1, "target_id": "vendor.example", "request_id": "vendor-late-sibling-export",
				"selection": []gin.H{{"log_id": "8001", "revision": first.Revision, "decision_hash": first.ResultHash}}}
			receipt := tokenWebJSON(t, f.request(t, "exports", f.root, f.csrf, export, 200))
			download := "exports/" + receipt["id"].(string) + "/download"
			f.request(t, download, f.root, f.csrf, gin.H{}, 200)
			if expire {
				if err := f.m.cleanupTokenMeter(t.Context(), time.Now()); err != nil {
					t.Fatal(err)
				}
				afterExpiry, _ := f.current(t)
				if afterExpiry.Revision != first.Revision || afterExpiry.ResultHash != first.ResultHash || afterExpiry.VendorJSON != first.VendorJSON {
					t.Fatal("same-key comparison revised immutable receipts during expiry")
				}
				var n int64
				rvCheck(t, f.m.storeDB.Model(&TokenMeterObservation{}).Where("log_id=8001").Count(&n).Error)
				if n != 0 {
					t.Fatal("settled sibling not expired")
				}
			}
			f.readPage(t, "live", f.now)
			next, v := f.current(t)
			t.Logf("sibling revision=%d risk=%t", next.Revision, next.Risk)
			if next.Revision != first.Revision+1 || !v.IdentityAmbiguous || v.SupplierDebit.State != "ambiguous" || v.SupplierDebit.Amount != nil ||
				v.OfficialCount.State != "ambiguous" || v.OfficialCount.InputTokens != nil || len(v.SupplierDebit.References) != 1 || len(v.OfficialCount.References) != 1 || next.Risk != first.Risk {
				t.Fatal("late sibling did not retract the current external values atomically", next.Revision, v)
			}
			var old TokenMeterFinding
			if err := f.m.storeDB.Where("source_epoch=? AND log_id=? AND revision=?", first.SourceEpoch, first.LogID, first.Revision).Take(&old).Error; err != nil || old.Current || old.EvidenceJSON != first.EvidenceJSON {
				t.Fatal("old published evidence changed", err)
			}
			f.request(t, download, f.root, f.csrf, gin.H{}, 409)
			tokenMeterDrain(t, f.m, f.now)
			stable, after := f.current(t)
			if stable.Revision != next.Revision || after.OfficialCount.State != "ambiguous" {
				t.Fatal("replayed ambiguity published again", stable.Revision, next.Revision)
			}
			t.Log("page 1: debit and official count verified; page 2: both ambiguous in the source commit; old revision preserved, old ZIP denied, repeated assessment unchanged")
		})
	}
}

func TestTokenMeterVendorDelayedIngestRehydratesFrozen(t *testing.T) {
	f := newTokenMeterVendorPageFixture(t, time.Now().Add(-8*24*time.Hour))
	f.readPage(t, "live", f.now)
	f.readPage(t, "ingest", f.now) // Establish the independent, lagging closure cursor.
	tokenMeterDrain(t, f.m, f.now)
	tokenMeterDrain(t, f.m, time.Now())
	if err := f.m.cleanupTokenMeter(t.Context(), time.Now()); err != nil {
		t.Fatal(err)
	}
	var remaining int64
	rvCheck(t, f.m.storeDB.Model(&TokenMeterObservation{}).Where("log_id=8001").Count(&remaining).Error)
	if remaining != 0 {
		t.Fatal("late receipt must start from frozen evidence only")
	}
	f.request(t, "evidence/vendor", f.root, f.csrf, f.receipt, 200)
	published, v := f.current(t)
	if v.SupplierDebit.State != "verified" || v.OfficialCount.State != "missing" {
		t.Fatal(v)
	}
	var seen int64
	for range 4 {
		f.readPage(t, "ingest", time.Now())
		if err := f.m.storeDB.Model(&TokenMeterObservation{}).Where("source_epoch='source-test' AND log_id=8001").Count(&seen).Error; err != nil {
			t.Fatal(err)
		}
		if seen == 1 {
			break
		}
	}
	if seen != 1 {
		t.Fatal("delayed source cursor did not reinsert the consumption")
	}
	f.request(t, "evidence/vendor", f.root, f.csrf, f.official(), 200)
	tokenMeterDrain(t, f.m, time.Now())
	current, v := f.current(t)
	if current.Revision != published.Revision+1 || v.SupplierDebit.Amount == nil || *v.SupplierDebit.Amount != "0.017" || v.OfficialCount.InputTokens == nil || *v.OfficialCount.InputTokens != "12002" {
		t.Fatal("frozen debit and new count did not survive reingest", current.Revision, v)
	}
	if err := f.m.storeDB.Model(&TokenMeterObservation{}).Where("source_epoch='source-test' AND log_id=8001").Update("next_check_at", 1).Error; err != nil {
		t.Fatal(err)
	}
	tokenMeterDrain(t, f.m, time.Now())
	stable, _ := f.current(t)
	if stable.Revision != current.Revision || stable.ResultHash != current.ResultHash {
		t.Fatal("identical reassessment published another revision")
	}
	t.Log("7-day observation expired; late debit published on frozen finding; delayed ingest returned original row; new official count and frozen debit merged in one successor; repeated evaluation stable")
}

func TestTokenMeterVendorSiblingBeforeRotatedReassessment(t *testing.T) {
	for _, siblingKey := range []string{"K2", "K0"} {
		t.Run(siblingKey, func(t *testing.T) {
			now := time.Now().Add(-65 * time.Minute)
			f := newTokenMeterVendorPageFixture(t, now)
			tokenMeterAddTestLog(t, f.m, 8002, f.at, 8, 100, 600000, f.receipt.SiteRequestID)
			f.setKeys("K0", "")
			f.readPage(t, "live", now)
			tokenMeterDrain(t, f.m, now)
			f.request(t, "evidence/vendor", f.root, f.csrf, f.receipt, 200)
			f.request(t, "evidence/vendor", f.root, f.csrf, f.official(), 200)
			tokenMeterDrain(t, f.m, now)
			first, _ := f.current(t)
			payload := gin.H{"source_epoch": "source-test", "from": f.at - 1, "to": f.at + 1, "target_id": "vendor.example", "request_id": "rotation-sibling-package",
				"selection": []gin.H{{"log_id": "8001", "revision": first.Revision, "decision_hash": first.ResultHash}}}
			download := "exports/" + tokenWebJSON(t, f.request(t, "exports", f.root, f.csrf, payload, 200))["id"].(string) + "/download"
			f.setKeys("K1", "K0")
			f.readPage(t, "ingest", now.Add(10*time.Minute))
			f.setKeys("K2", "K1")
			f.readPage(t, "repair", now.Add(55*time.Minute))
			f.request(t, download, f.root, f.csrf, gin.H{}, 200)
			if siblingKey == "K0" {
				f.setKeys("K0", "")
			}
			// The second consumption now matches only the observation pair,
			// or only the published pair. Neither has been reassessed yet.
			f.readPage(t, "live", now)
			assertAmbiguous := func(stage string) {
				t.Helper()
				_, v := f.current(t)
				if !v.IdentityAmbiguous || v.SupplierDebit.State != "ambiguous" || v.SupplierDebit.Amount != nil ||
					v.OfficialCount.State != "ambiguous" || v.OfficialCount.InputTokens != nil {
					t.Fatalf("%s still has a positive external receipt", stage)
				}
				f.request(t, download, f.root, f.csrf, gin.H{}, 409)
			}
			assertAmbiguous("source commit")
			tokenMeterDrain(t, f.m, now.Add(55*time.Minute))
			reopenTokenMeterHTTPFixture(t, f.tokenMeterWebFixture)
			assertAmbiguous("reassessment and SQLite reopen")
		})
	}
}

func TestTokenMeterVendorRotatedSharedFrozenRequest(t *testing.T) {
	for _, historicalPrevious := range []bool{false, true} {
		t.Run(fmt.Sprint("historical-previous-", historicalPrevious), func(t *testing.T) {
			now := time.Now()
			f := newTokenMeterVendorPageFixture(t, now.Add(-8*24*time.Hour))
			f.setKeys("K0", "")
			if historicalPrevious {
				f.setKeys("other", "K0")
			}
			f.readPage(t, "live", f.now)
			tokenMeterDrain(t, f.m, f.now)
			f.current(t)
			tokenMeterDrain(t, f.m, now)
			if err := f.m.cleanupTokenMeter(t.Context(), now); err != nil {
				t.Fatal(err)
			}
			f.setKeys("K1", "K0")
			at := now.Unix()/60*60 - 720
			tokenMeterAddTestLog(t, f.m, 8002, at, 8, 100, 600000, f.receipt.SiteRequestID)
			tokenMeterAddTestLog(t, f.m, 8003, at, 8, 100, 600000, "unrelated-control-identity")
			if _, err := f.m.scanTokenMeterPage(t.Context(), "ingest", now, 32); err != nil {
				t.Fatal(err)
			}
			var o TokenMeterObservation
			if err := f.m.storeDB.Where("source_epoch='source-test' AND log_id=8002").Take(&o).Error; err != nil || o.KeyID != "K1" || o.PreviousKeyID != "K0" {
				t.Fatal("missing overlap input", err)
			}
			f.setKeys("K2", "K1")
			r := f.receipt
			r.LogID, r.OccurredAt = "8002", at
			f.request(t, "evidence/vendor", f.root, f.csrf, r, 409)
			r.LogID, r.SiteRequestID = "8003", "unrelated-control-identity"
			f.request(t, "evidence/vendor", f.root, f.csrf, r, 200)
			t.Log("K2 reader verified K1-held input; persisted K0 overlap found the expired sibling's frozen identity; independent consumption accepted")
		})
	}
}

func TestTokenMeterVendorRotatedReceiptsAfterRestart(t *testing.T) {
	for _, path := range []string{"without-intermediate-assessment", "expiry-before-assessment", "two-rotations-before-expiry", "legacy-frozen-after-expiry", "legacy-present-awaiting-reassessment", "legacy-present-unchanged-projection"} {
		t.Run(path, func(t *testing.T) {
			now := time.Now().Add(-8 * 24 * time.Hour)
			f := newTokenMeterVendorPageFixture(t, now)
			f.setKeys("K0", "")
			f.readPage(t, "live", now)
			tokenMeterDrain(t, f.m, now)
			official := f.official()
			f.request(t, "evidence/vendor", f.root, f.csrf, f.receipt, 200)
			f.request(t, "evidence/vendor", f.root, f.csrf, official, 200)
			tokenMeterDrain(t, f.m, now)
			first, _ := f.current(t)
			oldExport := gin.H{"source_epoch": "source-test", "from": f.at - 1, "to": f.at + 1, "target_id": "vendor.example", "request_id": "before-rotation-export",
				"selection": []gin.H{{"log_id": "8001", "revision": first.Revision, "decision_hash": first.ResultHash}}}
			oldDownload := "exports/" + tokenWebJSON(t, f.request(t, "exports", f.root, f.csrf, oldExport, 200))["id"].(string) + "/download"
			f.setKeys("K1", "K0")
			f.readPage(t, "ingest", now.Add(10*time.Minute))
			if path == "expiry-before-assessment" {
				assertTokenMeterReceiptBridgeExpiry(t, f, first, "K1")
			}
			if path == "legacy-present-awaiting-reassessment" || path == "legacy-present-unchanged-projection" {
				// Old stores can retain a K0 finding beside a K1/K0
				// observation whose private receipt was erased on reread.
				if err := f.m.storeDB.Model(&TokenMeterObservation{}).Where("source_epoch='source-test' AND log_id=8001").Update("vendor_json", "").Error; err != nil {
					t.Fatal(err)
				}
			}
			if path == "legacy-frozen-after-expiry" {
				tokenMeterDrain(t, f.m, now.Add(10*time.Minute))
				middle, _ := f.current(t)
				// Pre-fix revisions recorded the K1/K0 identity but kept the
				// verified receipts' private digests at their import key K0.
				if err := f.m.storeDB.Model(&middle).Update("vendor_json", first.VendorJSON).Error; err != nil {
					t.Fatal(err)
				}
				if err := f.m.cleanupTokenMeter(t.Context(), time.Now()); err != nil {
					t.Fatal(err)
				}
			}
			if path != "legacy-present-unchanged-projection" {
				f.setKeys("K2", "K1")
			}
			f.readPage(t, "repair", now.Add(55*time.Minute))
			if path == "two-rotations-before-expiry" {
				assertTokenMeterReceiptBridgeExpiry(t, f, first, "K2")
				f.setKeys("K3", "K2")
				// With the observation gone, import validates directly against
				// the surviving pair. The original document is idempotent.
				f.request(t, "evidence/vendor", f.root, f.csrf, official, 200)
			}
			tokenMeterDrain(t, f.m, now.Add(55*time.Minute))
			reopenTokenMeterHTTPFixture(t, f.tokenMeterWebFixture)
			f.request(t, oldDownload, f.root, f.csrf, gin.H{}, 200)
			found, _ := f.current(t)
			detail := tokenWebJSON(t, f.request(t, "detection/detail", f.root, "", gin.H{"source_epoch": "source-test", "log_id": "8001", "revision": found.Revision}, 200))
			proof, err := json.Marshal(tokenObj(detail["frozen"])["vendor"])
			var vendor tokenMeterVendorEvidence
			if err != nil || json.Unmarshal(proof, &vendor) != nil || vendor.SupplierDebit.State != "verified" || vendor.OfficialCount.State != "verified" ||
				vendor.SupplierDebit.Amount == nil || *vendor.SupplierDebit.Amount != "0.017" || vendor.SupplierDebit.Unit != "USD" || vendor.OfficialCount.InputTokens == nil || *vendor.OfficialCount.InputTokens != "12002" ||
				!slices.Equal(vendor.SupplierDebit.References, []string{f.receipt.ReceiptSHA}) || !slices.Equal(vendor.SupplierDebit.Bindings, []string{f.receipt.BindingSHA}) ||
				!slices.Equal(vendor.OfficialCount.References, []string{official.ReceiptSHA}) || !slices.Equal(vendor.OfficialCount.Bindings, []string{official.BindingSHA}) {
				t.Fatal("reopened detail lost the original receipts or values", err)
			}
			export := gin.H{"source_epoch": "source-test", "from": f.at - 1, "to": f.at + 1, "target_id": "vendor.example", "request_id": "rotated-receipt-export",
				"selection": []gin.H{{"log_id": "8001", "revision": found.Revision, "decision_hash": found.ResultHash}}}
			id := tokenWebJSON(t, f.request(t, "exports", f.root, f.csrf, export, 200))["id"].(string)
			body := f.request(t, "exports/"+id+"/download", f.root, f.csrf, gin.H{}, 200).Body.Bytes()
			z, err := zip.NewReader(bytes.NewReader(body), int64(len(body)))
			if err != nil {
				t.Fatal(err)
			}
			payload, err := tokenMeterArchiveMember(z, "evidence.json", tokenMeterExportBytes)
			var rows []tokenMeterVendorEvidence
			if err != nil || json.Unmarshal(payload, &rows) != nil || len(rows) != 1 {
				t.Fatal("invalid evidence member", err)
			}
			alias := func(ref string) string {
				return "V-" + tokenMeterDigest(f.m.cfg.SessionSecret, "token-package-"+id+"-receipt", ref)[:20]
			}
			v := rows[0]
			if v.SupplierDebit.Amount == nil || *v.SupplierDebit.Amount != "0.017" || v.OfficialCount.InputTokens == nil || *v.OfficialCount.InputTokens != "12002" ||
				!slices.Equal(v.SupplierDebit.References, []string{alias(f.receipt.ReceiptSHA)}) || !slices.Equal(v.OfficialCount.References, []string{alias(official.ReceiptSHA)}) ||
				bytes.Contains(payload, []byte(f.receipt.ReceiptSHA)) || bytes.Contains(payload, []byte(official.ReceiptSHA)) || bytes.Contains(payload, []byte(f.receipt.SiteRequestID)) {
				t.Fatal("ZIP values, receipt aliases or redaction incorrect")
			}
			t.Logf("SQLite reopened, revision=%d; original debit=0.017 USD and count=12002 verified in detail and ZIP; original document and binding references reconciled", found.Revision)
		})
	}
}

func assertTokenMeterReceiptBridgeExpiry(t *testing.T, f tokenMeterVendorPageFixture, before TokenMeterFinding, key string) {
	t.Helper()
	if err := f.m.cleanupTokenMeter(t.Context(), time.Now()); err != nil {
		t.Fatal(err)
	}
	var retained int64
	if err := f.m.storeDB.Model(&TokenMeterObservation{}).Where("source_epoch=? AND log_id=?", before.SourceEpoch, before.LogID).Count(&retained).Error; err != nil || retained != 0 {
		t.Fatal("short-lived observation survived expiry", err, retained)
	}
	after, _ := f.current(t)
	proof, err := tokenMeterFrozenVendorIdentity(after)
	if err != nil || proof.KeyID != key || after.Revision != before.Revision+1 || after.PublishedAt != before.PublishedAt ||
		after.ResultHash != before.ResultHash || after.ReferenceVersion != before.ReferenceVersion || after.RulesJSON != before.RulesJSON || before.Risk != after.Risk {
		t.Fatal("bridge expiry changed the business judgment or lost the verified identity", err)
	}
}

func TestTokenMeterExpiredReceiptBridgeRetainsAmbiguity(t *testing.T) {
	now := time.Now().Add(-8 * 24 * time.Hour)
	f := newTokenMeterVendorPageFixture(t, now)
	tokenMeterAddTestLog(t, f.m, 8002, f.at, 8, 100, 600000, f.receipt.SiteRequestID)
	f.setKeys("K0", "")
	f.readPage(t, "live", now)
	tokenMeterDrain(t, f.m, now)
	f.request(t, "evidence/vendor", f.root, f.csrf, f.receipt, 200)
	f.request(t, "evidence/vendor", f.root, f.csrf, f.official(), 200)
	tokenMeterDrain(t, f.m, now)
	first, _ := f.current(t)
	payload := gin.H{"source_epoch": "source-test", "from": f.at - 1, "to": f.at + 1, "target_id": "vendor.example", "request_id": "retention-sibling-package",
		"selection": []gin.H{{"log_id": "8001", "revision": first.Revision, "decision_hash": first.ResultHash}}}
	download := "exports/" + tokenWebJSON(t, f.request(t, "exports", f.root, f.csrf, payload, 200))["id"].(string) + "/download"
	f.setKeys("K1", "K0")
	f.readPage(t, "ingest", now.Add(10*time.Minute))
	f.setKeys("K2", "K1")
	f.readPage(t, "repair", now.Add(55*time.Minute))
	var o TokenMeterObservation
	if err := f.m.storeDB.Where("source_epoch=? AND log_id=?", first.SourceEpoch, first.LogID).Take(&o).Error; err != nil {
		t.Fatal(err)
	}
	oldLive, err := tokenMeterVendorReceipts(o)
	if err != nil || len(oldLive) != 2 || oldLive[0].Ambiguous {
		t.Fatal("missing pre-correction live receipts", err)
	}
	f.setKeys("K0", "")
	f.readPage(t, "live", now) // Exact sibling of the frozen request.
	ambiguous, v := f.current(t)
	if !v.IdentityAmbiguous {
		t.Fatal("expected a proven shared identity")
	}
	// A pre-fix store can retain an uncorrected observation alongside the
	// proven ambiguity. Only one of the original documents survived in it.
	if err := f.m.storeDB.Model(&o).Update("vendor_json", tokenMeterProjectionJSON(oldLive[:1])).Error; err != nil {
		t.Fatal(err)
	}
	assertTokenMeterReceiptBridgeExpiry(t, f, ambiguous, "K2")
	reopenTokenMeterHTTPFixture(t, f.tokenMeterWebFixture)
	_, v = f.current(t)
	if !v.IdentityAmbiguous || v.SupplierDebit.Amount != nil || v.OfficialCount.InputTokens != nil ||
		!slices.Equal(v.SupplierDebit.References, []string{f.receipt.ReceiptSHA}) ||
		!slices.Equal(v.OfficialCount.References, []string{f.official().ReceiptSHA}) {
		t.Fatal("expiry restored a disputed receipt or discarded its reference")
	}
	f.request(t, download, f.root, f.csrf, gin.H{}, 409)
}

func TestTokenMeterVendorWithdrawBeforeReassessment(t *testing.T) {
	for _, path := range []string{"source-returns-to-A", "B-has-equal-value-replacements", "unbridged-key-rotation"} {
		t.Run(path, func(t *testing.T) {
			now := time.Now().Add(-65 * time.Minute)
			f := newTokenMeterVendorPageFixture(t, now)
			f.setKeys("K0", "")
			f.readPage(t, "live", now)
			tokenMeterDrain(t, f.m, now)
			post := func(r tokenMeterVendorRecord) { f.request(t, "evidence/vendor", f.root, f.csrf, r, 200) }
			post(f.receipt)
			post(f.official())
			tokenMeterDrain(t, f.m, now)
			a, _ := f.current(t)
			pack := func(row TokenMeterFinding, key string) string {
				t.Helper()
				export := gin.H{"source_epoch": "source-test", "from": f.at - 1, "to": f.at + 1, "target_id": "vendor.example", "request_id": key,
					"selection": []gin.H{{"log_id": "8001", "revision": row.Revision, "decision_hash": row.ResultHash}}}
				return "exports/" + tokenWebJSON(t, f.request(t, "exports", f.root, f.csrf, export, 200))["id"].(string) + "/download"
			}
			oldDownload := pack(a, "withdrawal-pkg-A")
			f.request(t, oldDownload, f.root, f.csrf, gin.H{}, 200)
			changeID := func(id string) {
				t.Helper()
				if _, err := f.m.prodDB.Exec("UPDATE logs SET request_id=? WHERE id=8001", id); err != nil {
					t.Fatal(err)
				}
			}
			const requestB = "new-synthetic-consumption-identity"
			if path == "unbridged-key-rotation" {
				f.setKeys("K2", "K1") // A was last seen under K0 only.
			} else {
				changeID(requestB)
				f.setKeys("K1", "K0")
			}
			f.readPage(t, "ingest", now.Add(10*time.Minute))
			// A is already disproved in this source commit. Do not drain
			// the assessment queue or replace the last business outcome.
			f.request(t, oldDownload, f.root, f.csrf, gin.H{}, 409)
			withdrawn, external := f.current(t)
			if withdrawn.Risk != a.Risk || withdrawn.RulesJSON != a.RulesJSON || withdrawn.Revision != a.Revision+1 ||
				external.SupplierDebit.Amount != nil || external.OfficialCount.InputTokens != nil || withdrawn.VendorJSON != "" {
				t.Fatal("external withdrawal changed the business outcome or kept a positive receipt")
			}
			detail := tokenWebJSON(t, f.request(t, "detection/detail", f.root, "", gin.H{"source_epoch": "source-test", "log_id": "8001", "revision": withdrawn.Revision}, 200))
			if detail["upstream_cost"] != nil || tokenObj(detail["frozen"])["vendor"] != nil {
				t.Fatal("current detail still presents A")
			}
			if path == "source-returns-to-A" {
				changeID(f.receipt.SiteRequestID)
				f.setKeys("K2", "K1")
				f.readPage(t, "repair", now.Add(55*time.Minute))
				tokenMeterDrain(t, f.m, now.Add(55*time.Minute))
				_, v := f.current(t)
				if v.SupplierDebit.Amount != nil || v.OfficialCount.InputTokens != nil {
					t.Fatal("A revived without a receipt")
				}
			} else if path == "B-has-equal-value-replacements" {
				// Same amount and count cannot authorize a different pair
				// of original documents, even inside the same supplier.
				for _, r := range []tokenMeterVendorRecord{f.receipt, f.official()} {
					r.SiteRequestID = requestB
					r.ReceiptSHA = tokenMeterHash([]byte("replacement-" + r.Kind))
					r.BindingSHA = tokenMeterHash([]byte("replacement-bridge-" + r.Kind))
					post(r)
				}
				tokenMeterDrain(t, f.m, now.Add(10*time.Minute))
				b, v := f.current(t)
				if v.SupplierDebit.Amount == nil || *v.SupplierDebit.Amount != "0.017" || v.OfficialCount.InputTokens == nil || *v.OfficialCount.InputTokens != "12002" {
					t.Fatal("B receipts not verified")
				}
				f.request(t, pack(b, "withdrawal-pkg-B"), f.root, f.csrf, gin.H{}, 200)
			}
			reopenTokenMeterHTTPFixture(t, f.tokenMeterWebFixture)
			f.request(t, oldDownload, f.root, f.csrf, gin.H{}, 409)
			t.Log("old package unavailable from corrected source commit and after SQLite reopen; prior business outcome retained pending recheck")
		})
	}
}
