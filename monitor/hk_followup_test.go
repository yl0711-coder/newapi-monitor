package monitor

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

func TestFollowUpMergesTheNamesakesDays(t *testing.T) {
	st := UsageSettings{DormantDays: 7, DropPct: 50, LowBalanceUSD: 1}
	dates := make([]string, followUpWindowDays)
	h := hkFollowUp{byName: map[string]map[int]float64{"moved": {28: 4, 29: 6}}, byID: map[int64]map[int]float64{5: {20: 1}}}
	main := map[int]float64{10: 100}
	days, extra, from0 := h.merge("moved", main, 0)
	if from0 != 0 || extra != 10 || days[10] != 100 || days[29] != 6 || len(main) != 1 {
		t.Fatalf("%v %v %v", days, extra, main)
	}
	if _, need := classifyMember(TrackedUser{}, main, nil, 0, dates, 0, st); !need {
		t.Fatal("without Hong Kong the customer looks gone")
	}
	if got, need := classifyMember(TrackedUser{}, days, nil, 0, dates, 0, st); need {
		t.Fatalf("customer active at Hong Kong reported: %+v", got)
	}
	if same, extra, from := h.merge("other", main, 3); extra != 0 || len(same) != 1 || from != 3 {
		t.Fatalf("%v %v %v", same, extra, from)
	}
	// Main account opened on day 29: the Hong Kong share must stay within the total.
	low := 0.5
	late, extra, first := h.merge("moved", nil, 29)
	if got, need := classifyMember(TrackedUser{}, late, &low, 0, dates, first, st); !need || first != 28 || got.Spend30USD != extra {
		t.Fatalf("%+v first %d hk %v", got, first, extra)
	}
	const from = int64(1000 * 86400)
	for _, x := range []struct {
		u    HKTrackedUser
		want int
	}{{HKTrackedUser{UserID: 5, AddedAt: from + 25*86400}, 20}, {HKTrackedUser{UserID: 6, AddedAt: from + 25*86400}, 26},
		{HKTrackedUser{UserID: 6, AddedAt: from + 90*86400}, followUpWindowDays}, {HKTrackedUser{UserID: 6, AddedAt: 1}, 0}, {HKTrackedUser{UserID: 6, AddedAt: from - 60}, 0}} {
		if got := h.eligibleFrom(x.u, from); got != x.want {
			t.Fatalf("%+v: %d want %d", x.u, got, x.want)
		}
	}
}

func TestFollowUpListsHKOnlyCustomersAndSaysWhenHKIsMissing(t *testing.T) {
	m, _ := hkUserFixture(t, siteusage.SiteName{ID: 5, Name: "hk-only"})
	m.cfg.LocalSnapshotOnly, m.cfg.UsageFactsLocalReadOnly, m.cfg.UsageFactsReadEnabled = false, false, false
	a, _ := createUsageMemberTestGroups(t, m)
	now := time.Now().Unix()
	if err := m.storeDB.Create(&HKTrackedUser{UserID: 5, Username: "hk-only", GroupID: a.ID, AddedAt: now - 90*86400, Active: true}).Error; err != nil {
		t.Fatal(err)
	}
	find := func(hk hkFollowUp) *FollowUpMember {
		t.Helper()
		list, err := m.computeFollowUpsCompleteWindow(t.Context(), now, hk)
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range list {
			if c.GroupID == a.ID && len(c.Members) == 1 {
				return &c.Members[0]
			}
		}
		return nil
	}
	to := followUpDayStart(now + usageTZOffsetSec)
	hk := m.readHKFollowUp(t.Context(), to-int64(followUpWindowDays)*86400, to)
	if got := find(hk); len(hk.users) != 1 || got == nil || got.Site != "hk" || got.BalanceUSD != nil || got.Username != "hk-only" {
		t.Fatalf("%+v %+v", hk, got)
	}
	// No company and no main-site user at all: the customer must still show.
	bare, _ := hkUserFixture(t, siteusage.SiteName{ID: 5, Name: "hk-only"})
	bare.cfg.LocalSnapshotOnly, bare.cfg.UsageFactsLocalReadOnly, bare.cfg.UsageFactsReadEnabled = false, false, false
	for _, table := range []any{&TrackedUser{}, &CustomerGroup{}} {
		if err := bare.storeDB.Where("1 = 1").Delete(table).Error; err != nil {
			t.Fatal(err)
		}
	}
	if list, err := bare.computeFollowUpsCompleteWindow(t.Context(), now, hk); err != nil || len(list) != 1 || len(list[0].Members) != 1 {
		t.Fatalf("%+v %v", list, err)
	}
	hk.byID = map[int64]map[int]float64{5: {23: 1, 29: 1}}
	if got := find(hk); got != nil {
		t.Fatalf("active Hong Kong customer reported: %+v", got)
	}
	m.hkUsageDB += ".missing"
	if hk := m.readHKFollowUp(t.Context(), to-86400, to); hk.note == "" || len(hk.users) != 0 {
		t.Fatalf("a missing Hong Kong store must be said: %+v", hk)
	}
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.JSON(http.StatusOK, followUpResponse(followUpComputation{HKNote: "x"}))
	var body map[string]any
	if _ = json.Unmarshal(w.Body.Bytes(), &body); body["hk_note"] != "x" {
		t.Fatal(body)
	}
}
