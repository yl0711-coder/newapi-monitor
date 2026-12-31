package monitor

import (
	"github.com/gin-gonic/gin"
	"strings"
	"testing"
	"time"
)

func TestSeedanceCaseOwnershipConflict(t *testing.T) {
	m, r := wbFixture(t)
	d, a := sdFixtureCaseWithAlias(t, m, r, "alpha")
	other, b := sdFixtureCaseWithAlias(t, m, r, "second")
	wrong := gin.H{"Version": 1, "Stage": "create", "Identifier": "unknown", "Observed": time.Now().Unix(), "Source": "customer", "Delivery": other.ID}
	wbCall(t, m, r, a+"/evidence", wrong, nil, 409)
	wbCall(t, m, r, a+"/report", gin.H{"Audience": "customer", "Delivery": other.ID, "Export": true}, nil, 409)
	wbCall(t, m, r, a+"/preview", gin.H{"Delivery": other.ID, "Version": 1, "Spec": sdSpec{Mode: "standard", Kind: "text", Scenario: "success", Resolution: "480p", Payer: "support", Duration: 4}}, nil, 409)
	p, x := sdPrepare(t, m, r, a, "success", "", true)
	x["Delivery"], x["CaseID"] = d.ID, strings.TrimPrefix(b, "/seedance/cases/")
	wbCall(t, m, r, p+"/confirm", x, nil, 409)
	var count int64
	for _, table := range []string{"sd_budget_hold", "sd_step", "sd_evidence"} {
		rvCheck(t, m.storeDB.Table(table).Count(&count).Error)
		if count != 0 {
			t.Fatal("write outside selection", table)
		}
	}
}
func TestSeedanceStageEvidence(t *testing.T) {
	m, r := wbFixture(t)
	_, path := sdFixtureCase(t, m, r)
	p, x := sdPrepare(t, m, r, path, "link_expired", "", true)
	wbCall(t, m, r, p+"/confirm", x, nil, 202)
	id := strings.TrimPrefix(p, "/seedance/runs/")
	for i := 1; i <= 3; i++ {
		rvCheck(t, m.sdPoll(t.Context(), id, time.Now().Unix()+int64(i*60)))
	}
	wbCall(t, m, r, p+"/probe", gin.H{"Version": 1, "Seq": 4}, nil, 200)
	var b sdRun
	rvCheck(t, m.storeDB.Table("sd_run").Where("id=?", id).Take(&b).Error)
	a := b
	a.ID = "previous"
	a.State = "failed"
	v, verdict, err := sdAssessStages(m.storeDB, a, b, true)
	rvCheck(t, err)
	if v.Generation != "已成功" || v.Artifact != "核验时不可取" || !strings.Contains(v.Delivery, "异常") || !strings.Contains(v.Customer, "待客户") || strings.Contains(verdict, "原 Key 可用") {
		t.Fatal(v, verdict)
	}
	for _, spec := range []sdSpec{{Kind: "image", Asset: "sample-image"}, {Kind: "text", Partial: true}, {Kind: "text", Duration: 7}} {
		spec.Mode, spec.Parent = "retest", a.ID
		b.Summary = wbJSON(spec)
		if strings.Contains(sdConclusion(a, b), "已恢复") {
			t.Fatal("unmatched retest")
		}
	}
	b.Artifact = false
	b.Version++
	if !strings.Contains(sdConclusion(a, b), "缺少产物") {
		t.Fatal("replacement overclaimed")
	}
}
