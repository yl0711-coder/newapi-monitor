package monitor

import (
	"database/sql"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
)

func TestTokenMeterVendorRequestReceipts(t *testing.T) {
	f := tokenWebFixture(t)
	m := f.m
	const request = "fixture-vendor-one-consumption"
	const id = 7001
	observation := m.tokenMeterObservation("fixture", tokenMeterSourceRow{id: id, at: f.at, channel: sql.NullInt64{Int64: 8, Valid: true},
		model: sql.NullString{String: "model-a", Valid: true}, request: sql.NullString{String: request, Valid: true},
		prompt: sql.NullString{String: "100", Valid: true}, output: sql.NullString{String: "10", Valid: true},
		quota: tokenMeterVendorTestQuota(120), other: []byte(tokenMeterPriceFixture)}, time.Now().Unix())
	if err := m.storeDB.Create(&observation).Error; err != nil {
		t.Fatal(err)
	}
	debit := "0.000000000000000017"
	r := tokenMeterVendorRecord{Kind: tokenMeterSupplierDebit, SourceEpoch: "fixture", LogID: json.Number("7001"), OccurredAt: f.at, ChannelID: 8,
		Supplier: "supplier-one.example", Model: "text-model", SiteRequestID: request, ReceiptSHA: tokenMeterHash([]byte("wallet-receipt")), BindingSHA: tokenMeterHash([]byte("binding-1")),
		Amount: &debit, Unit: "USD"}
	post := func(record tokenMeterVendorRecord, want int) bool {
		t.Helper()
		out := tokenWebJSON(t, f.request(t, "evidence/vendor", f.root, f.csrf, record, want))
		changed, _ := out["changed"].(bool)
		return changed
	}
	load := func() TokenMeterObservation {
		t.Helper()
		var o TokenMeterObservation
		if err := m.storeDB.Where("source_epoch='fixture' AND log_id=?", id).Take(&o).Error; err != nil {
			t.Fatal(err)
		}
		return o
	}
	decide := func() tokenMeterDecision {
		t.Helper()
		d, err := m.decideTokenMeter(t.Context(), load(), tokenMeterEntry{Status: "pending"}, time.Now().Unix())
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	save := func(d tokenMeterDecision) {
		t.Helper()
		if err := m.storeDB.Transaction(func(tx *gorm.DB) error { return persistTokenMeterDecision(tx, d) }); err != nil {
			t.Fatal(err)
		}
	}
	check := func(rev int64, debitState, countState string) (TokenMeterFinding, tokenMeterVendorEvidence) {
		t.Helper()
		var rows []TokenMeterFinding
		if err := m.storeDB.Where("source_epoch='fixture' AND log_id=? AND current=1", id).Find(&rows).Error; err != nil || len(rows) != 1 {
			t.Fatal("expected exactly one current contribution", len(rows), err)
		}
		var e struct {
			Vendor tokenMeterVendorEvidence `json:"vendor"`
		}
		if json.Unmarshal([]byte(rows[0].EvidenceJSON), &e) != nil || rows[0].Revision != rev || e.Vendor.SupplierDebit.State != debitState || e.Vendor.OfficialCount.State != countState {
			t.Fatal("unexpected frozen revision", rows[0].Revision, e.Vendor)
		}
		return rows[0], e.Vendor
	}
	f.request(t, "evidence/vendor", f.admin, "", r, 403)
	f.request(t, "evidence/vendor", f.root, "", r, 403)
	for _, change := range []func(*tokenMeterVendorRecord){
		func(r *tokenMeterVendorRecord) { r.Model = "wrong" }, func(r *tokenMeterVendorRecord) { r.Supplier = "wrong.example" },
		func(r *tokenMeterVendorRecord) { r.ChannelID++ }, func(r *tokenMeterVendorRecord) { r.OccurredAt++ },
		func(r *tokenMeterVendorRecord) { r.SiteRequestID = "fixture-sibling-request" }, func(r *tokenMeterVendorRecord) { r.LogID = "8" },
	} {
		wrong := r
		change(&wrong)
		post(wrong, 409)
	}
	sibling := observation
	sibling.LogID++
	if err := m.storeDB.Create(&sibling).Error; err != nil {
		t.Fatal(err)
	}
	otherConsumption := r
	otherConsumption.LogID = "7002"
	post(r, 409)
	post(otherConsumption, 409)
	if err := m.storeDB.Delete(&sibling).Error; err != nil {
		t.Fatal(err)
	}
	stale := decide()
	if !post(r, 200) || post(r, 200) || strings.Contains(load().VendorJSON, request) {
		t.Fatal("receipt did not bind privately/idempotently")
	}
	save(stale)
	if load().NextCheckAt != 1 {
		t.Fatal("stale decision consumed newer receipt")
	}
	save(decide())
	first, e := check(1, "verified", "missing")
	if e.SupplierDebit.Amount == nil || *e.SupplierDebit.Amount != debit || e.OfficialCount.InputTokens != nil || first.ActualQuota == nil || *first.ActualQuota != 120 {
		t.Fatal("precision, missing count or local accounting changed", e)
	}
	count := "9007199254740993"
	official := r
	official.Kind, official.Amount, official.Unit, official.InputTokens = tokenMeterOfficialCount, nil, "", &count
	official.ReceiptSHA, official.Protocol = tokenMeterHash([]byte("official-receipt")), "responses"
	post(official, 409)
	official.Protocol = "messages"
	if !post(official, 200) {
		t.Fatal("exact official record did not queue")
	}
	save(decide())
	second, e := check(2, "verified", "verified")
	if e.OfficialCount.InputTokens == nil || *e.OfficialCount.InputTokens != count || e.OfficialCount.FixedInputSHA != official.FixedInputSHA || second.Risk != first.Risk {
		t.Fatal("official count or original risk changed", e)
	}
	official.FixedInputSHA, official.ReceiptSHA = tokenMeterHash([]byte("approved fixed input")), tokenMeterHash([]byte("official with digest"))
	if !post(official, 200) {
		t.Fatal("stronger equal count not queued")
	}
	save(decide())
	second, e = check(3, "verified", "verified")
	if e.OfficialCount.FixedInputSHA != official.FixedInputSHA || e.OfficialCount.InputTokens == nil || *e.OfficialCount.InputTokens != count {
		t.Fatal("later input digest lost", e)
	}
	detail := tokenWebJSON(t, f.request(t, "detection/detail", f.root, "", gin.H{"source_epoch": r.SourceEpoch, "log_id": r.LogID, "revision": second.Revision}, 200))
	if tokenObj(detail["upstream_cost"])["amount"] != debit || detail["actual_quota"] != "120" {
		t.Fatal("detail conflated site and supplier money")
	}
	export := gin.H{"source_epoch": r.SourceEpoch, "from": f.at - 1, "to": f.at + 1, "target_id": r.Supplier, "request_id": "vendor-export-fixture",
		"selection": []gin.H{{"log_id": r.LogID, "revision": second.Revision, "decision_hash": second.ResultHash}}}
	if second.Risk {
		t.Fatal("a receipt alone escalated a non-candidate")
	}
	f.request(t, "exports", f.root, f.csrf, export, 409)
	for _, edit := range []func(*TokenMeterObservation){
		func(o *TokenMeterObservation) { o.SourceEpoch = "other" }, func(o *TokenMeterObservation) { o.LogID++ },
		func(o *TokenMeterObservation) { o.Model = "changed" }, func(o *TokenMeterObservation) { o.MappedModel = "changed" },
		func(o *TokenMeterObservation) { o.Supplier = "new.example" }, func(o *TokenMeterObservation) { o.KeyID = "rotated" },
		func(o *TokenMeterObservation) { o.RequestHMAC = tokenMeterHash([]byte("sibling")) },
	} {
		changed := load()
		edit(&changed)
		if tokenMeterBoundVendor(changed) != nil {
			t.Fatal("receipt survived changed identity")
		}
	}
	// Late supplier correction after the observation is gone. Keep both
	// witnesses and all unrelated fields of the original finding.
	if err := m.storeDB.Where("source_epoch='fixture' AND log_id=?", id).Delete(&TokenMeterObservation{}).Error; err != nil {
		t.Fatal(err)
	}
	oldSibling := second
	oldSibling.LogID++
	var siblingEvidence map[string]json.RawMessage
	_ = json.Unmarshal([]byte(oldSibling.EvidenceJSON), &siblingEvidence)
	var identity map[string]json.RawMessage
	_ = json.Unmarshal(siblingEvidence["identity"], &identity)
	identity["log_id"] = json.RawMessage("7002")
	siblingEvidence["identity"] = json.RawMessage(tokenMeterProjectionJSON(identity))
	oldSibling.EvidenceJSON = tokenMeterProjectionJSON(siblingEvidence)
	if err := m.storeDB.Create(&oldSibling).Error; err != nil {
		t.Fatal(err)
	}
	post(official, 409) // Other consumption survives only in a frozen finding.
	if err := m.storeDB.Delete(&oldSibling).Error; err != nil {
		t.Fatal(err)
	}
	post(official, 200)
	check(3, "verified", "verified")
	disputed := r
	other := "0"
	disputed.Amount, disputed.ReceiptSHA = &other, tokenMeterHash([]byte("second-debit"))
	if !post(disputed, 200) || post(disputed, 200) {
		t.Fatal("conflicting receipt lost or duplicated")
	}
	third, e := check(4, "conflict", "verified")
	if e.SupplierDebit.Amount != nil || len(e.SupplierDebit.References) != 2 || !slices.Contains(e.SupplierDebit.References, r.ReceiptSHA) ||
		!slices.Contains(e.SupplierDebit.References, disputed.ReceiptSHA) || *third.ActualQuota != 120 || third.Risk != first.Risk || third.ResultHash == second.ResultHash {
		t.Fatal("lost witness, changed site accounting or stale revision", e)
	}
	var observations int64
	if err := m.storeDB.Model(&TokenMeterObservation{}).Where("source_epoch='fixture' AND log_id=?", id).Count(&observations).Error; err != nil || observations != 0 {
		t.Fatal("late evidence recreated expired observation")
	}
	official.FixedInputSHA, official.ReceiptSHA = tokenMeterHash([]byte("different structured input")), tokenMeterHash([]byte("different official binding"))
	if !post(official, 200) {
		t.Fatal("official input conflict not published")
	}
	_, e = check(5, "conflict", "conflict")
	if e.OfficialCount.InputTokens != nil || e.OfficialCount.FixedInputSHA != "" || len(e.OfficialCount.References) != 2 {
		t.Fatal("official conflict retained an asserted count", e)
	}
	pool, err := m.storeDB.DB()
	if err != nil || pool.Close() != nil {
		t.Fatal("could not close isolated main store")
	}
	db, err := gorm.Open(sqlite.Open(m.cfg.StorePath), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	m = &Monitor{cfg: m.cfg, storeDB: db}
	reopened, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	check(5, "conflict", "conflict")
	t.Log("isolated HTTP import, detail and SQLite reopen: 120 site quota; supplier USD 0.000000000000000017; official count 9007199254740993; non-candidate export denied; shared identity rejected; later contradictions withheld both external values, 1 current contribution across 5 revisions")
}

func tokenMeterVendorTestQuota(v int64) *int64 { return &v }

func TestTokenMeterVendorExactAmountsAndCounts(t *testing.T) {
	for _, raw := range []string{"-1", "1e9", "1/3", "0.", "NaN", "1.0000000000000000009"} {
		r := tokenMeterVendorRecord{Kind: tokenMeterSupplierDebit, Amount: &raw, Unit: "USD"}
		if _, ok := r.value(); ok {
			t.Fatal("invalid receipt amount", raw)
		}
	}
	for _, tc := range [][2]string{{"0", "0"}, {"100.00", "100"}, {"0.0034000", "0.0034"}, {"9007199254740993.01", "9007199254740993.01"}} {
		v, ok := (tokenMeterVendorRecord{Kind: tokenMeterSupplierDebit, Amount: &tc[0], Unit: "credits"}).value()
		if !ok || v != tc[1] {
			t.Fatal(tc)
		}
	}
	for _, raw := range []string{"-1", "1.0", "9223372036854775808", "+1", "01"} {
		r := tokenMeterVendorRecord{Kind: tokenMeterOfficialCount, InputTokens: &raw, FixedInputSHA: tokenMeterHash([]byte("input"))}
		if _, ok := r.value(); ok {
			t.Fatal("invalid official count", raw)
		}
	}
	zero := "0"
	if v, ok := (tokenMeterVendorRecord{Kind: tokenMeterOfficialCount, InputTokens: &zero, FixedInputSHA: tokenMeterHash([]byte("input"))}).value(); !ok || v != "0" {
		t.Fatal("lost explicit zero")
	}
}
