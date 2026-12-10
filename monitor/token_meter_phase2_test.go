package monitor

import (
	"archive/zip"
	"bytes"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

func TestTokenMeterHistoricReceiptExport(t *testing.T) {
	value := "0"
	refs := []string{tokenMeterHash([]byte("retained receipt"))}
	bindings := []string{tokenMeterHash([]byte("retained bridge"))}
	verified := tokenMeterVendorEvidence{
		SupplierDebit: tokenMeterSupplierDebitEvidence{State: "verified", Amount: &value, Unit: "USD", References: refs, Bindings: bindings},
		OfficialCount: tokenMeterOfficialCountEvidence{State: "verified", InputTokens: &value, References: refs, Bindings: bindings},
	}
	next := verified
	next.OfficialCount.FixedInputSHA = tokenMeterHash([]byte("previously missing input identity"))
	if !tokenMeterVerifiedReceiptsStillMatch(verified, next) {
		t.Fatal("additional corroboration invalidated an exact zero receipt")
	}
	for _, change := range []func(*tokenMeterVendorEvidence){
		func(v *tokenMeterVendorEvidence) { v.SupplierDebit.References = bindings },
		func(v *tokenMeterVendorEvidence) { v.SupplierDebit.Bindings = refs },
		func(v *tokenMeterVendorEvidence) { v.OfficialCount.References = bindings },
		func(v *tokenMeterVendorEvidence) { v.OfficialCount.Bindings = refs },
	} {
		next = verified
		change(&next)
		if tokenMeterVerifiedReceiptsStillMatch(verified, next) {
			t.Fatal("different receipt or binding approved solely on equal values")
		}
	}
	for _, bad := range []string{"missing", "ambiguous", "conflict"} {
		next = verified
		next.SupplierDebit.State = bad
		if tokenMeterVerifiedReceiptsStillMatch(verified, next) {
			t.Fatalf("allowed previously verified charge after %s", bad)
		}
		next = verified
		next.OfficialCount.State = bad
		if tokenMeterVerifiedReceiptsStillMatch(verified, next) {
			t.Fatalf("allowed previously verified count after %s", bad)
		}
	}
}

func TestTokenMeterPhase2DetailAndExport(t *testing.T) {
	m := tokenMeterTestMonitor(t)
	now := time.Now()
	at := now.Unix()/60*60 - 120
	const request = "synthetic-second-phase-request"
	tokenMeterAddTestLog(t, m, 80001, at, 7, 100, 600000, request)
	if _, err := m.prodDB.Exec("UPDATE logs SET other=? WHERE id=80001", strings.ReplaceAll(tokenMeterPriceFixture, "text-model", "claude-opus-5")); err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Create(&FinanceChannelDomainPeriod{ChannelID: 7, FromHourTs: at/3600*3600 - 3600, Domain: "4sapi.com"}).Error; err != nil {
		t.Fatal(err)
	}
	if _, err := m.scanTokenMeterPage(t.Context(), "live", now, 32); err != nil {
		t.Fatal(err)
	}
	tokenMeterDrain(t, m, now)
	m.cfg.SessionSecret = strings.Repeat("fixture-", 6)
	m.cfg.TokenMeterExportScopesJSON = fmt.Sprintf(`[{"id":"4sapi.com","source_epoch":"source-test","from":%d,"to":%d,"channel_ids":[7],"allow_customer_pricing":true}]`, at-100, at+100)
	f := tokenMeterWebFixture{m: m, r: gin.New(), root: m.signSession("local-phase2", roleRoot, now.Unix())}
	m.RegisterRoutes(f.r)
	f.csrf = tokenMeterDigest(m.cfg.SessionSecret, "token-csrf", f.root)
	readDetail := func(rev int) map[string]any {
		return tokenWebJSON(t, f.request(t, "detection/detail", f.root, "", gin.H{"source_epoch": "source-test", "log_id": "80001", "revision": rev}, 200))
	}
	initial := readDetail(1)
	if len(initial["fixed_evals"].([]any)) != 6 || initial["upstream_cost"] != nil {
		t.Fatal("expected six independent Opus controls and no receipt")
	}
	amount, tokens := "0.001234567890123456", "9007199254740993"
	r := tokenMeterVendorRecord{Kind: "supplier_debit", SourceEpoch: "source-test", LogID: "80001", OccurredAt: at, ChannelID: 7, Supplier: "4sapi.com", Model: "claude-opus-5", SiteRequestID: request, ReceiptSHA: tokenMeterHash([]byte("test wallet")), BindingSHA: tokenMeterHash([]byte("test binding")), Amount: &amount, Unit: "USD"}
	f.request(t, "evidence/vendor", f.root, f.csrf, r, 200)
	r.Kind, r.Amount, r.Unit, r.InputTokens, r.Protocol = "official_count", nil, "", &tokens, "messages"
	r.FixedInputSHA, r.ReceiptSHA = tokenMeterHash([]byte("synthetic original input")), tokenMeterHash([]byte("synthetic official record"))
	f.request(t, "evidence/vendor", f.root, f.csrf, r, 200)
	tokenMeterDrain(t, m, now)
	reopenTokenMeterHTTPFixture(t, &f)
	findings := tokenMeterTestFacts(t, f.m)
	if len(findings) != 1 || findings[0].Revision != 2 || *findings[0].ActualQuota != 600000 || *findings[0].FormulaDelta != 599880 {
		t.Fatal("revised row must replace its contribution without changing site accounting")
	}
	detail := readDetail(2)
	v := tokenObj(tokenObj(detail["frozen"])["vendor"])
	if tokenObj(v["supplier_debit"])["amount"] != amount || tokenObj(v["official_count"])["input_tokens"] != tokens || tokenObj(detail["upstream_cost"])["amount"] != amount || readDetail(1)["upstream_cost"] != nil {
		t.Fatal("reopened immutable revisions or numeric precision changed")
	}
	var lastPackage string
	for _, prices := range []bool{false, true} {
		q := gin.H{"source_epoch": "source-test", "target_id": "4sapi.com", "include_customer_pricing": prices, "from": at - 1, "to": at + 1, "request_id": fmt.Sprintf("synthetic-phase-two-%t", prices), "selection": []gin.H{{"log_id": "80001", "revision": 2, "decision_hash": findings[0].ResultHash}}}
		receipt := tokenWebJSON(t, f.request(t, "exports", f.root, f.csrf, q, 200))
		lastPackage = receipt["id"].(string)
		w := f.request(t, "exports/"+receipt["id"].(string)+"/download", f.root, f.csrf, gin.H{}, 200)
		z, err := zip.NewReader(bytes.NewReader(w.Body.Bytes()), int64(w.Body.Len()))
		if err != nil {
			t.Fatal(err)
		}
		payload, err := tokenMeterArchiveMember(z, "evidence.json", tokenMeterExportBytes)
		if err != nil {
			t.Fatal(err)
		}
		var rows []map[string]any
		if err := json.Unmarshal(payload, &rows); err != nil || len(rows) != 1 {
			t.Fatal("expected one exported row", err)
		}
		row := rows[0]
		if len(row["fixed_evals"].([]any)) != 2 || tokenObj(row["supplier_debit"])["amount"] != amount || tokenObj(row["official_count"])["input_tokens"] != tokens || bytes.Contains(payload, []byte(request)) || bytes.Contains(payload, []byte(r.ReceiptSHA)) || bytes.Contains(payload, []byte("opus-a-118")) {
			t.Fatal("package scope, exact values or aliases incorrect")
		}
		csvBytes, err := tokenMeterArchiveMember(z, "requests.csv", tokenMeterExportBytes)
		if err != nil {
			t.Fatal(err)
		}
		matrix, err := csv.NewReader(bytes.NewReader(csvBytes)).ReadAll()
		if err != nil || len(matrix) != 2 {
			t.Fatal(err)
		}
		fields := map[string]string{}
		for i, k := range matrix[0] {
			fields[k] = matrix[1][i]
		}
		if fields["official_input_tokens"] != tokens || fields["upstream_wallet"] != amount || fields["supplier_debit_unit"] != "USD" || prices != (fields["actual_quota"] == "600000") || fields["estimated_low_quota"] != "" {
			t.Fatal("CSV mixes accounting scopes or invents an estimate")
		}
	}
	if dir := os.Getenv("TOKEN_METER_PHASE2_FIXTURE"); dir != "" {
		b, err := json.Marshal(detail)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(dir, "phase2-detail.json"), b, 0600); err != nil {
			t.Fatal(err)
		}
	}
	// A later live page discovers that this request ID was reused. The old
	// ZIP must stop being downloadable as soon as the new row is committed.
	f.m.prodDB = m.prodDB
	next := now.Add(2 * time.Minute)
	tokenMeterAddTestLog(t, f.m, 80002, now.Unix()/60*60+1, 7, 100, 120, request)
	if _, err := f.m.scanTokenMeterPage(t.Context(), "live", next, 32); err != nil {
		t.Fatal(err)
	}
	f.request(t, "exports/"+lastPackage+"/download", f.root, f.csrf, gin.H{}, 409)
	t.Log("synthetic consumption=1 revisions=2 site_quota=600000 direct_difference=599880 estimate=null supplier_debit_USD=0.001234567890123456 official_count=9007199254740993 internal_controls=6 supplier_controls=2")
}
