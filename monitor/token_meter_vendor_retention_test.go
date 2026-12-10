package monitor

import (
	"archive/zip"
	"bytes"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

func TestTokenMeterSameKeyReceiptsAtExpiry(t *testing.T) {
	for _, sample := range []string{"first", "additional", "conflict", "corrected-site"} {
		for _, order := range []string{"cleanup-first", "assess-first"} {
			t.Run(sample+"/"+order, func(t *testing.T) {
				at := time.Now().Add(-7 * 24 * time.Hour)
				f := newTokenMeterVendorPageFixture(t, at)
				f.m.cfg.TokenMeterExportScopesJSON = fmt.Sprintf(`[{"id":"vendor.example","source_epoch":"source-test","from":%d,"to":%d,"channel_ids":[8],"allow_customer_pricing":true}]`, f.at-200, f.at+200)
				f.setKeys("K0", "")
				f.readPage(t, "live", at)
				tokenMeterDrain(t, f.m, at)
				post := func(r tokenMeterVendorRecord) {
					t.Helper()
					if tokenWebJSON(t, f.request(t, "evidence/vendor", f.root, f.csrf, r, 200))["changed"] != true {
						t.Fatal("document was not accepted")
					}
				}
				official := f.official()
				hasDebit := sample == "additional" || sample == "conflict"
				if hasDebit {
					post(f.receipt)
					if sample == "conflict" {
						post(official)
					}
					tokenMeterDrain(t, f.m, at)
				}
				before, _ := f.current(t)
				wantQuota := int64(600000)
				if before.ActualQuota == nil || *before.ActualQuota != wantQuota {
					t.Fatal("incorrect initial debit")
				}
				if sample == "corrected-site" {
					f.readPage(t, "ingest", at)
					wantQuota = 900000
					if _, err := f.m.prodDB.Exec("UPDATE logs SET quota=? WHERE id=8001", wantQuota); err != nil {
						t.Fatal(err)
					}
					for range 2 {
						f.readPage(t, "ingest", time.Now())
					}
				}
				next := official
				if sample == "conflict" {
					other := "12003"
					next.InputTokens = &other
					next.ReceiptSHA = tokenMeterHash([]byte("disputed count"))
					next.BindingSHA = tokenMeterHash([]byte("second binding proof"))
				}
				post(next)
				if order == "assess-first" {
					tokenMeterDrain(t, f.m, time.Now())
				}
				for i := range 2 {
					if err := f.m.cleanupTokenMeter(t.Context(), time.Now()); err != nil {
						t.Fatal(err)
					}
					if sample == "corrected-site" && order == "cleanup-first" && i == 0 {
						var queued TokenMeterObservation
						if err := f.m.storeDB.Where("source_epoch=? AND log_id=?", before.SourceEpoch, before.LogID).Take(&queued).Error; err != nil ||
							queued.CheckedAt != 0 || queued.Quota == nil || *queued.Quota != wantQuota || tokenMeterBoundVendor(queued) == nil {
							t.Fatal("cleanup did not leave the corrected debit and receipt queued together", err)
						}
						current, _ := f.current(t)
						if current.Revision != before.Revision {
							t.Fatal("cleanup published the receipt against stale site facts")
						}
					}
					tokenMeterDrain(t, f.m, time.Now())
				}
				reopenTokenMeterHTTPFixture(t, f.tokenMeterWebFixture)
				var rows int64
				if err := f.m.storeDB.Model(&TokenMeterObservation{}).Where("source_epoch=? AND log_id=?", before.SourceEpoch, before.LogID).Count(&rows).Error; err != nil || rows != 0 {
					t.Fatal("observation did not expire", rows, err)
				}
				result, _ := f.current(t)
				if result.Revision != before.Revision+1 || result.Risk != before.Risk ||
					result.ActualQuota == nil || *result.ActualQuota != wantQuota {
					t.Fatal("receipt and latest site accounting did not produce exactly one revision", result.Revision)
				}
				detail := tokenWebJSON(t, f.request(t, "detection/detail", f.root, "", gin.H{"source_epoch": result.SourceEpoch, "log_id": "8001", "revision": result.Revision}, 200))
				raw, err := json.Marshal(tokenObj(detail["frozen"])["vendor"])
				var local tokenMeterVendorEvidence
				if err != nil || json.Unmarshal(raw, &local) != nil || detail["actual_quota"] != fmt.Sprint(wantQuota) {
					t.Fatal("missing vendor projection in detail", err)
				}
				export := gin.H{"source_epoch": result.SourceEpoch, "from": f.at - 1, "to": f.at + 1, "target_id": result.Supplier, "request_id": "queued-receipt-export", "include_customer_pricing": true,
					"selection": []gin.H{{"log_id": "8001", "revision": result.Revision, "decision_hash": result.ResultHash}}}
				id := tokenWebJSON(t, f.request(t, "exports", f.root, f.csrf, export, 200))["id"].(string)
				body := f.request(t, "exports/"+id+"/download", f.root, f.csrf, gin.H{}, 200).Body.Bytes()
				z, err := zip.NewReader(bytes.NewReader(body), int64(len(body)))
				if err != nil {
					t.Fatal(err)
				}
				rowCSV, err := tokenMeterArchiveMember(z, "requests.csv", tokenMeterExportBytes)
				if err != nil {
					t.Fatal(err)
				}
				rowsCSV, err := csv.NewReader(bytes.NewReader(rowCSV)).ReadAll()
				if err != nil || len(rowsCSV) != 2 {
					t.Fatal("expected one exported consumption", err)
				}
				values := map[string]string{}
				for i, column := range rowsCSV[0] {
					values[column] = rowsCSV[1][i]
				}
				if values["actual_quota"] != fmt.Sprint(wantQuota) || values["revision"] != fmt.Sprint(result.Revision) {
					t.Fatal("exported debit or revision disagrees with detail")
				}
				raw, err = tokenMeterArchiveMember(z, "evidence.json", tokenMeterExportBytes)
				var shared []tokenMeterVendorEvidence
				if err != nil || json.Unmarshal(raw, &shared) != nil || len(shared) != 1 || bytes.Contains(raw, []byte(f.receipt.SiteRequestID)) || bytes.Contains(raw, []byte(next.ReceiptSHA)) {
					t.Fatal("invalid supplier export", err)
				}
				refs, bindings := []string{official.ReceiptSHA}, []string{official.BindingSHA}
				if sample == "conflict" {
					refs, bindings = append(refs, next.ReceiptSHA), append(bindings, next.BindingSHA)
				}
				if !slices.Equal(local.OfficialCount.Bindings, bindings) || !slices.Equal(local.OfficialCount.References, refs) {
					t.Fatal("detail lost an original count or its binding")
				}
				for i, ref := range refs {
					refs[i] = "V-" + tokenMeterDigest(f.m.cfg.SessionSecret, "token-package-"+id+"-receipt", ref)[:20]
				}
				if !slices.Equal(shared[0].OfficialCount.References, refs) {
					t.Fatal("ZIP lost a document's redacted reference")
				}
				for _, v := range []tokenMeterVendorEvidence{local, shared[0]} {
					if sample == "conflict" {
						if v.OfficialCount.State != "conflict" || v.OfficialCount.InputTokens != nil {
							t.Fatal("contradictory counts produced a number")
						}
					} else if v.OfficialCount.State != "verified" || v.OfficialCount.InputTokens == nil || *v.OfficialCount.InputTokens != "12002" {
						t.Fatal("official count missing")
					}
					if !hasDebit {
						if v.SupplierDebit.State != "missing" || v.SupplierDebit.Amount != nil {
							t.Fatal("unexpected external debit")
						}
					} else if v.SupplierDebit.State != "verified" || v.SupplierDebit.Amount == nil || *v.SupplierDebit.Amount != "0.017" || v.SupplierDebit.Unit != "USD" {
						t.Fatal("prior debit lost")
					}
				}
				t.Logf("SQLite reopened, same key, observations=%d revision=%d->%d, matched detail/ZIP: actual_quota=%d official_input=%q debit=%s count=%s count_documents=%d", rows, before.Revision, result.Revision, wantQuota, values["official_input_tokens"], local.SupplierDebit.State, local.OfficialCount.State, len(refs))
			})
		}
	}
}

func TestTokenMeterPendingReceiptsAllowLaterExpiry(t *testing.T) {
	now := time.Now().Add(-8 * 24 * time.Hour)
	f := newTokenMeterVendorPageFixture(t, now)
	f.setKeys("K0", "")
	f.readPage(t, "live", now)
	tokenMeterDrain(t, f.m, now)
	prior, _ := f.current(t)
	const corrected = "corrected-request-at-retention"
	if _, err := f.m.prodDB.Exec("UPDATE logs SET request_id=? WHERE id=8001", corrected); err != nil {
		t.Fatal(err)
	}
	f.readPage(t, "ingest", now.Add(10*time.Minute))
	official := f.official()
	official.SiteRequestID = corrected
	f.request(t, "evidence/vendor", f.root, f.csrf, official, 200)

	// Complete the first page with 999 valid receipts whose epoch still
	// awaits assessment. Put an ordinary expiring observation behind it.
	db := f.m.storeDB
	if err := db.Exec(`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<999)
INSERT INTO token_meter_observations (source_epoch,log_id,created_at,channel_id,model,mapped_model,protocol,supplier,key_id,request_hmac,vendor_json,next_check_at)
SELECT 'pending-epoch',i,o.created_at,o.channel_id,o.model,o.mapped_model,o.protocol,o.supplier,o.key_id,printf('%064x',i),
json_set(o.vendor_json,'$[0].Epoch','pending-epoch','$[0].LogID',i,'$[0].RequestHMAC',printf('%064x',i)),1
FROM n CROSS JOIN token_meter_observations o WHERE o.source_epoch=? AND o.log_id=?`, prior.SourceEpoch, prior.LogID).Error; err != nil {
		t.Fatal(err)
	}
	tail := TokenMeterObservation{SourceEpoch: "pending-epoch", LogID: 1000, CreatedAt: f.at + 1}
	if err := db.Create(&tail).Error; err != nil {
		t.Fatal(err)
	}
	clean := func() {
		t.Helper()
		if err := f.m.cleanupTokenMeter(t.Context(), time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	clean()
	var remaining, queued int64
	if err := db.Model(&TokenMeterObservation{}).Count(&remaining).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Model(&TokenMeterObservation{}).Where("next_phase=? AND next_check_at=1 AND vendor_json<>''", tokenMeterReceiptAwaitingFinding).Count(&queued).Error; err != nil || queued != 1000 || remaining != queued {
		t.Fatal("pending first page blocked the expiring tail or lost receipt input", queued, remaining, err)
	}
	current, old := f.current(t)
	if current.Revision != prior.Revision || old.OfficialCount.InputTokens != nil {
		t.Fatal("corrected request was published on the old identity")
	}
	tokenMeterDrain(t, f.m, time.Now())
	clean()
	reopenTokenMeterHTTPFixture(t, f.tokenMeterWebFixture)
	current, vendor := f.current(t)
	identity, err := tokenMeterFrozenVendorIdentity(current)
	want := nginxEvidenceIDHMAC(f.m.cfg.NginxEvidenceHMACKey, "oneapi-request-id", corrected)
	if err != nil || identity.RequestHMAC != want || vendor.OfficialCount.InputTokens == nil || *vendor.OfficialCount.InputTokens != "12002" ||
		!slices.Equal(vendor.OfficialCount.References, []string{official.ReceiptSHA}) {
		t.Fatal("ordinary reassessment did not publish the corrected receipt", err)
	}
	if err := f.m.storeDB.Model(&TokenMeterObservation{}).Where("source_epoch=? AND log_id=?", current.SourceEpoch, current.LogID).Count(&remaining).Error; err != nil || remaining != 0 {
		t.Fatal("published short-lived witness did not expire", remaining, err)
	}
	t.Log("first 1000 pending receipts protected, later ordinary input expired, corrected identity received its count after assessment and SQLite reopen")
}
