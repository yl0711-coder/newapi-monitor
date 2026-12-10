package monitor

import (
	"archive/zip"
	"bytes"
	"database/sql"
	"encoding/json"
	"fmt"
	"math/big"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/yl0711-coder/newapi-monitor/internal/metering"
	"gorm.io/gorm"
)

func TestTokenMeterCacheFreezeRestartExport(t *testing.T) {
	f := tokenWebFixture(t)
	m := f.m
	now := f.at
	status, length := 200, int64(4160)
	edge := tokenMeterEntry{Status: "linked", Mode: "full", Route: "/v1/messages", HTTP: &status, Bytes: &length, LengthState: "valid", Encoding: "identity", Refs: []string{"fixture-private-edge"}}
	sourceCacheRatio := 0.1
	seed := func(id, ch, at, fresh, read, quota int64, adjust ...func(*TokenMeterObservation)) TokenMeterObservation {
		t.Helper()
		var fields map[string]any
		if e := json.Unmarshal([]byte(tokenMeterPriceFixture), &fields); e != nil {
			t.Fatal(e)
		}
		fields["cache_tokens"] = read
		fields["cache_ratio"] = sourceCacheRatio
		model := sql.NullString{String: "cache-freeze-model", Valid: true}
		group := sql.NullString{String: "cache-fixture-group", Valid: true}
		other, e := json.Marshal(fields)
		if e != nil {
			t.Fatal(e)
		}
		stream := true
		raw := tokenMeterSourceRow{id: id, at: at, user: sql.NullInt64{Int64: 409, Valid: true}, channel: sql.NullInt64{Int64: ch, Valid: true}, model: model, group: group, prompt: sql.NullString{String: strconv.FormatInt(fresh, 10), Valid: true}, output: sql.NullString{String: "10", Valid: true}, stream: &stream, quota: &quota, other: other}
		o := m.tokenMeterObservation("fixture", raw, now)
		for _, change := range adjust {
			change(&o)
		}
		if e := m.storeDB.Create(&o).Error; e != nil {
			t.Fatal(e)
		}
		return o
	}
	evaluateEdge := func(o TokenMeterObservation, observed tokenMeterEntry, when int64) tokenMeterDecision {
		t.Helper()
		d, e := m.decideTokenMeter(t.Context(), o, observed, when)
		if e != nil {
			t.Fatal(e)
		}
		if e = m.storeDB.Transaction(func(tx *gorm.DB) error { return persistTokenMeterDecision(tx, d) }); e != nil {
			t.Fatal(e)
		}
		return d
	}
	evaluate := func(o TokenMeterObservation, when int64) tokenMeterDecision { return evaluateEdge(o, edge, when) }
	for i := int64(0); i < 3; i++ {
		evaluate(seed(900100+i, 21, now-30, 100, 900, 210), now)
	}
	candidate := seed(900303, 8, now, 1000, 0, 1020)
	initial := evaluate(candidate, now+1)
	unpack := func(d tokenMeterDecision) metering.Assessment {
		var proof struct{ Assessment metering.Assessment }
		if e := json.Unmarshal([]byte(d.f.EvidenceJSON), &proof); e != nil {
			t.Fatal(e)
		}
		if !d.f.Risk || proof.Assessment.Cache == nil || proof.Assessment.Cache.Changed != 3 || proof.Assessment.Cache.Compared != 3 {
			t.Fatal("frozen cache hit missing")
		}
		return proof.Assessment
	}
	first := unpack(initial)
	for idx, tc := range []struct {
		name   string
		change func(*TokenMeterObservation)
		size   int64
	}{
		{"another customer", func(o *TokenMeterObservation) { o.UserID++ }, length},
		{"another protocol", func(o *TokenMeterObservation) { o.Protocol = "different-protocol" }, length},
		{"another size", func(*TokenMeterObservation) {}, length + 65},
	} {
		for i := range 3 {
			unrelated := seed(int64(910000+10*idx+i), 8, now, 1000, 0, 2222, tc.change)
			observed := edge
			observed.Bytes = &tc.size
			if !evaluateEdge(unrelated, observed, now+1).f.Risk {
				t.Fatal("expected independently confirmed pricing deviation", tc.name)
			}
		}
		current := unpack(evaluate(candidate, now+1))
		if current.Reference.Frozen || current.Reference.Count != 3 || current.Reference.Version != first.Reference.Version {
			t.Fatal("unrelated deviations changed the candidate reference", tc.name, current.Reference)
		}
		t.Logf("%s: three unrelated risks; candidate cache hit with three live controls", tc.name)
	}
	sourceCacheRatio = 0.2
	for i := int64(0); i < 3; i++ {
		control := seed(920100+i, 21, now-30, 100, 900, 300)
		wantKey := control.PriceJSON
		if control.PriceJSON == candidate.PriceJSON {
			t.Fatal("source projections of different cache ratios share a price cohort")
		}
		if i == 0 {
			if err := m.storeDB.Model(&control).Update("price_json", "legacy-layout-only").Error; err != nil {
				t.Fatal(err)
			}
			control.PriceJSON = "legacy-layout-only"
		}
		evaluate(control, now)
		var actual string
		if err := m.storeDB.Model(&control).Select("price_json").Where("log_id=?", control.LogID).Scan(&actual).Error; err != nil || actual != wantKey {
			t.Fatal("legacy price cohort not repaired from retained rates", err)
		}
	}
	rateB := seed(920303, 8, now, 1000, 0, 1020)
	baseB := unpack(evaluate(rateB, now+1))
	if baseB.Reference.Count != 3 || baseB.Reference.Frozen {
		t.Fatal("rate .2 mixed with .1 controls before the freeze", baseB.Reference)
	}
	sourceCacheRatio = 0.1
	for i := int64(0); i < 3; i++ {
		unpack(evaluate(seed(900400+i, 8, now, 1000, 0, 1020), now+1))
	}
	checkB := unpack(evaluate(rateB, now+2))
	if checkB.Reference.Frozen || checkB.Reference.Version != baseB.Reference.Version || checkB.Reference.Count != 3 {
		t.Fatal("three .1 risks froze .2 controls for the same customer", checkB.Reference)
	}
	t.Log("same customer/config: actual source rates .1 and .2 keep three controls each; three .1 risks do not freeze .2")
	// A 30-day reference record is still on disk, but its contemporary
	// witnesses are twenty days too old for an unrelated first assessment.
	ancient := now - 20*86400
	windowUser := func(o *TokenMeterObservation) { o.UserID = 940; o.ArrivedAt = o.CreatedAt }
	for i := int64(0); i < 3; i++ {
		evaluate(seed(940100+i, 21, ancient-30, 100, 900, 210, windowUser), ancient)
	}
	oldRisk := evaluate(seed(940200, 8, ancient, 1000, 0, 1020, windowUser), ancient+1)
	if unpack(oldRisk).Reference.Count != 3 {
		t.Fatal("missing old test reference")
	}
	for i := int64(0); i < 3; i++ {
		onlyPrice := evaluate(seed(940300+i, 8, now, 1000, 0, 2222, windowUser), now+1)
		if !onlyPrice.f.Risk || onlyPrice.f.ReferenceVersion != "" {
			t.Fatal("expected current pricing deviation without a time-compatible reference")
		}
	}
	current := evaluate(seed(940400, 8, now, 1000, 0, 1020, windowUser), now+2)
	var firstEvent struct{ Assessment metering.Assessment }
	if err := json.Unmarshal([]byte(current.f.EvidenceJSON), &firstEvent); err != nil || current.f.Risk || !firstEvent.Assessment.Reference.Frozen || firstEvent.Assessment.Reference.Count != 0 {
		t.Fatal("unbound 20-day-old controls incorrectly used today", current.f.Risk, firstEvent.Assessment.Reference, err)
	}
	t.Log("retained twenty-day-old reference, no current citation and no eligible controls: frozen count=0")
	if e := m.storeDB.Where("source_epoch='fixture' AND channel_id=21").Delete(&TokenMeterObservation{}).Error; e != nil {
		t.Fatal(e)
	}
	reopenTokenMeterHTTPFixture(t, f)
	m = f.m
	var o TokenMeterObservation
	if e := m.storeDB.Where("source_epoch='fixture' AND log_id=?", candidate.LogID).Take(&o).Error; e != nil {
		t.Fatal(e)
	}
	d := evaluate(o, now+20*86400)
	after := unpack(d)
	if !after.Reference.Frozen || first.Reference.Version != after.Reference.Version || !reflect.DeepEqual(first.Cache, after.Cache) {
		t.Fatal("cache rule changed after primary-store restart")
	}
	var saved TokenMeterFinding
	if e := m.storeDB.Where("current=1 AND source_epoch='fixture' AND log_id=?", candidate.LogID).Take(&saved).Error; e != nil {
		t.Fatal(e)
	}
	for i, size := range []int64{4097, 4096} {
		shifted := edge
		shifted.Bytes = &size
		shift := evaluateEdge(seed(950000+int64(i), 8, now, 1000, 0, 1020), shifted, now+20*86400)
		ref := unpack(shift).Reference
		if ref.Version == first.Reference.Version || ref.OriginalVersion != first.Reference.Version || ref.OriginalTolerance == nil || *ref.OriginalTolerance != 0 || ref.Tolerance != length-size || !ref.Frozen {
			t.Fatal("reused references did not record the applied request-size tolerance", size, ref)
		}
		q := gin.H{"source_epoch": "fixture", "from": now - 1, "to": now + 1, "target_id": "supplier-one.example", "request_id": fmt.Sprint("shifted-size-", size), "selection": []gin.H{
			{"log_id": strconv.FormatInt(saved.LogID, 10), "revision": saved.Revision, "decision_hash": saved.ResultHash},
			{"log_id": strconv.FormatInt(shift.o.LogID, 10), "revision": shift.f.Revision, "decision_hash": shift.f.ResultHash},
		}}
		receipt := tokenWebJSON(t, f.request(t, "exports", f.root, f.csrf, q, 200))
		w := f.request(t, "exports/"+receipt["id"].(string)+"/download", f.root, f.csrf, gin.H{}, 200)
		zipFile, err := zip.NewReader(bytes.NewReader(w.Body.Bytes()), int64(w.Body.Len()))
		if err != nil {
			t.Fatal(err)
		}
		raw, err := tokenMeterArchiveMember(zipFile, "evidence.json", 65536)
		var exported []struct {
			Version         string `json:"reference_version"`
			OriginalVersion string `json:"original_reference_version"`
			Entry           struct {
				Size string `json:"request_length"`
			} `json:"entry"`
			Reference struct {
				Tolerance         string `json:"tolerance_bytes"`
				OriginalTolerance string `json:"original_tolerance_bytes"`
			} `json:"reference"`
			Samples []struct {
				Usage struct {
					Size string `json:"request_bytes"`
				}
			} `json:"reference_samples"`
		}
		if err != nil || json.Unmarshal(raw, &exported) != nil || len(exported) != 2 {
			t.Fatal("invalid re-bound export", err)
		}
		parent, item := exported[0], exported[1]
		if parent.OriginalVersion != "" {
			parent, item = item, parent
		}
		if parent.Version == "" || item.Version == parent.Version || item.OriginalVersion != parent.Version {
			t.Fatal("derived reference did not cite the original record alias in the same supplier package")
		}
		if item.Entry.Size != strconv.FormatInt(size, 10) || item.Reference.OriginalTolerance != "0" || item.Reference.Tolerance != strconv.FormatInt(length-size, 10) || len(item.Samples) != 3 {
			t.Fatal("export cannot reproduce applied tolerance", item)
		}
		for _, sample := range item.Samples {
			if sample.Usage.Size != strconv.FormatInt(length, 10) {
				t.Fatal("export missing original sample size", sample)
			}
		}
		t.Logf("frozen bytes %d -> %d, original tolerance 0, applied %d; supplier export reconciled", length, size, ref.Tolerance)
	}
	scopes := m.cfg.TokenMeterExportScopesJSON
	for _, price := range []bool{false, true} {
		m.cfg.TokenMeterExportScopesJSON = strings.Replace(scopes, `"allow_customer_pricing":true`, fmt.Sprintf(`"allow_customer_pricing":%t`, price), 1)
		q := gin.H{"source_epoch": "fixture", "from": now - 1, "to": now + 1, "target_id": "supplier-one.example", "request_id": fmt.Sprint("cache-freeze-export-", price), "include_customer_pricing": price, "selection": []gin.H{{"log_id": strconv.FormatInt(candidate.LogID, 10), "revision": saved.Revision, "decision_hash": saved.ResultHash}}}
		if !price {
			q["include_customer_pricing"] = true
			f.request(t, "exports", f.root, f.csrf, q, 403)
			q["include_customer_pricing"] = false
		}
		receipt := tokenWebJSON(t, f.request(t, "exports", f.root, f.csrf, q, 200))
		w := f.request(t, "exports/"+receipt["id"].(string)+"/download", f.root, f.csrf, gin.H{}, 200)
		z, e := zip.NewReader(bytes.NewReader(w.Body.Bytes()), int64(w.Body.Len()))
		if e != nil {
			t.Fatal(e)
		}
		b, e := tokenMeterArchiveMember(z, "evidence.json", 65536)
		if e != nil {
			t.Fatal(e)
		}
		var items []map[string]any
		if e = json.Unmarshal(b, &items); e != nil || len(items) != 1 {
			t.Fatal("invalid frozen supplier evidence")
		}
		for _, s := range []string{"fixture-private-edge", `"log_id"`, "price_key", "verified_provider_group", "cache-fixture-group"} {
			if bytes.Contains(b, []byte(s)) {
				t.Fatal("internal field in supplier package")
			}
		}
		item := items[0]
		ref := item["reference_samples"].([]any)
		comp := item["cache_comparison"].(map[string]any)["samples"].([]any)
		if len(ref) != 3 || len(comp) != 3 {
			t.Fatal("supplier cache comparison missing referees")
		}
		for i, s := range ref {
			r := s.(map[string]any)
			c := comp[i].(map[string]any)
			ops := r["cache_inputs"].(map[string]any)
			out := c["fractions"].(map[string]any)
			if ops["fresh"] != "100" || ops["read"] != "900" || ops["write"] != "0" || c["sample_alias"] != r["sample_alias"] {
				t.Fatal("supplier missing auditable counts or alias")
			}
			if !price {
				if out["weighted_input_per_token"] != nil || strings.Contains(string(b), "historical_price_operands") {
					t.Fatal("unauthorized pricing in archive")
				}
				continue
			}
			val := item["historical_price_operands"].(map[string]any)["cache_ratio"].(string)
			rate, ok := new(big.Rat).SetString(val)
			if !ok {
				t.Fatal("invalid exported ratio")
			}
			cost := new(big.Rat).Mul(big.NewRat(900, 1), rate)
			cost.Add(cost, big.NewRat(100, 1)).Quo(cost, big.NewRat(1000, 1))
			if cost.RatString() != out["weighted_input_per_token"] || cost.RatString() != "19/100" {
				t.Fatal("cannot reproduce frozen cache price from export")
			}
		}
	}
	t.Log("normal_sources_removed=true sqlite_reopened=true pre_and_post_cache=hit frozen_peers=3 fresh_read=100/900 normalized_input_cost=19/100 authorized_export_recomputed=true unpriced_export_redacted=true")
}
