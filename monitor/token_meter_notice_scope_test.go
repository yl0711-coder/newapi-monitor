package monitor

import (
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
	"testing"

	"gorm.io/gorm"
)

func seedTokenScopeFinding(t *testing.T, m *Monitor, id, at, ch int64, epoch, model, group, level string, quota int64, mark bool) TokenMeterFinding {
	t.Helper()
	per := int64(100)
	o := TokenMeterObservation{SourceEpoch: epoch, LogID: id, ChannelID: ch, Model: model, MappedModel: "mapped-" + group, GroupName: group, Protocol: "protocol-" + group, Route: "/" + group}
	f := TokenMeterFinding{SourceEpoch: epoch, LogID: id, Revision: 1, Current: true, Risk: true, OccurredAt: at, PublishedAt: at, ChannelID: ch, Model: model, GroupName: group, UserID: 1 + id%2,
		EventKey: tokenMeterEventKey(o), RulesJSON: fmt.Sprintf(`[{"code":"input_amplification","level":%q,"status":"hit"}]`, level), EvidenceJSON: `{"assessment":{"input_multiple":"6"}}`, ActualQuota: &quota, QuotaPerUnit: &per, Unit: "quota", Subject: "wallet"}
	if err := m.storeDB.Transaction(func(tx *gorm.DB) error {
		if e := tx.Create(&f).Error; e != nil {
			return e
		}
		if mark {
			return markTokenMeterEvent(tx, f)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return f
}

func TestTokenMeterNoticeChannelModelScope(t *testing.T) {
	for _, tc := range []struct {
		name, level, severity, usd string
		groups                     []string
		quota                      int64
	}{
		{"correlated_same", "correlated", "SEV2", "0.300000", []string{"one", "one", "one"}, 10},
		{"correlated_split", "correlated", "SEV2", "0.300000", []string{"one", "one", "two"}, 10},
		{"inferred_same", "inferred", "SEV3", "5.000000", []string{"one", "one", "one", "one", "one"}, 100},
		{"inferred_split", "inferred", "SEV3", "5.000000", []string{"one", "one", "one", "two", "two"}, 100},
	} {
		t.Run(tc.name, func(t *testing.T) {
			web := tokenWebFixture(t)
			m := web.m
			m.cfg.TokenMeterEnabled = true
			m.cfg.TokenMeterClusterUSD = 5
			m.cfg.TokenMeterSingleUSD = 100
			const at, channel = int64(1740000000), int64(10)
			const epoch, model = "scope", "requested-model"
			n := len(tc.groups)
			last := at + int64(n-1)
			seedTokenScopeFinding(t, m, 101, last-900, channel, epoch, model, "old", tc.level, tc.quota, true)
			seedTokenScopeFinding(t, m, 102, at, channel, epoch, "different-model", "one", tc.level, tc.quota, true)
			seedTokenScopeFinding(t, m, 103, at, 11, epoch, model, "one", tc.level, tc.quota, true)
			seedTokenScopeFinding(t, m, 104, at, channel, "other-epoch", model, "one", tc.level, tc.quota, true)
			// Reconcile exactly at the final window end; the other scopes cannot
			// fill a missing member even though their timestamps match.
			detailCounts := map[string]int{}
			for i, g := range tc.groups[:n-1] {
				f := seedTokenScopeFinding(t, m, int64(i+1), last, channel, epoch, model, g, tc.level, tc.quota, true)
				detailCounts[f.EventKey]++
			}
			stage := func() {
				t.Helper()
				for i := 0; i < 2; i++ {
					if err := m.stageTokenMeterEvents(t.Context(), last, false); err != nil {
						t.Fatal(err)
					}
				}
			}
			stage()
			var count int64
			if e := m.storeDB.Model(&TokenMeterNotice{}).Count(&count).Error; e != nil || count != 0 {
				t.Fatal("unrelated scope or old row crossed the threshold", e)
			}
			final := seedTokenScopeFinding(t, m, int64(n), last, channel, epoch, model, tc.groups[n-1], tc.level, tc.quota, true)
			detailCounts[final.EventKey]++
			stage()
			var notices []TokenMeterNotice
			if err := m.storeDB.Find(&notices).Error; err != nil || len(notices) != 1 {
				t.Fatal("expected one isolated notice", len(notices), err)
			}
			notice := notices[0]
			window := tokenMeterNoticeWindow(final)
			if notice.EventKey != window.EventKey || notice.Severity != tc.severity || notice.Status != "paused" {
				t.Fatal("incorrect notification scope/severity")
			}
			var ev TokenMeterEvent
			if err := m.storeDB.First(&ev, "event_key=?", notice.EventKey).Error; err != nil {
				t.Fatal(err)
			}
			var summary tokenMeterNoticeSummary
			if err := json.Unmarshal([]byte(ev.SummaryJSON), &summary); err != nil {
				t.Fatal(err)
			}
			if summary.Requests != n || summary.Customers != 2 || summary.WalletUSD != tc.usd || (tc.level == "correlated" && summary.Correlated != n) || (tc.level == "inferred" && summary.Weak != n) {
				t.Fatal("cohort totals do not reconcile")
			}
			body, e := tokenMeterNoticeBody("https://offline.invalid", ev, notice)
			if e != nil {
				t.Fatal(e)
			}
			_, tail, ok := strings.Cut(body, "/#")
			if !ok {
				t.Fatal("missing notification drilldown")
			}
			link, e := url.ParseQuery(tail)
			if e != nil || link.Get("token_event") != window.EventKey || link.Get("token_epoch") != epoch || link.Get("token_from") != fmt.Sprint(last-899) || link.Get("token_to") != fmt.Sprint(last+1) {
				t.Fatal("frozen navigation window mismatch")
			}
			lookup := func(key string) []any {
				t.Helper()
				q := map[string]any{"source_epoch": link.Get("token_epoch"), "from": last - 899, "to": last + 1, "event_key": key, "status": "candidate"}
				web.request(t, "detection/query", "", "", q, 401)
				report := tokenWebJSON(t, web.request(t, "detection/query", web.admin, "", q, 200))
				return report["items"].([]any)
			}
			rows := lookup(link.Get("token_event"))
			if len(rows) != n {
				t.Fatal("notification drilldown missing group members", len(rows))
			}
			for k, want := range detailCounts {
				if k == window.EventKey || len(lookup(k)) != want {
					t.Fatal("detailed event regrouped")
				}
			}
			stage()
			if err := m.storeDB.Model(&TokenMeterNotice{}).Count(&count).Error; err != nil || count != 1 {
				t.Fatal("duplicate mail", err)
			}
			t.Logf("level=%s groups=%d requests=%d wallet_usd=%s notices=%d severity=%s model_channel_epoch_and_time_isolated=true", tc.level, len(detailCounts), n, summary.WalletUSD, count, notice.Severity)
		})
	}
}

func TestTokenMeterNoticeRekeysLegacy(t *testing.T) {
	m := newTestMonitor(t)
	m.cfg.TokenMeterSingleUSD = 100
	const at = int64(1740000000)
	var f TokenMeterFinding
	for id := int64(1); id <= 3; id++ {
		f = seedTokenScopeFinding(t, m, id, at, 12, "old-epoch", "model", "old-group", "correlated", 10, false)
	}
	// Prior-version fine-grained detail IDs, open notices and already delivered
	// receipts predate notification-window fields. The original URL stays valid.
	legacy := TokenMeterEvent{EventKey: f.EventKey, Status: "active", Severity: "SEV2", Revision: 3, FirstSeenAt: at, LastSeenAt: at, WindowFrom: at - 899, WindowTo: at + 1}
	if e := m.storeDB.Create(&legacy).Error; e != nil {
		t.Fatal(e)
	}
	for _, status := range []string{"sent", "paused"} {
		n := TokenMeterNotice{ID: "legacy-" + status, EventKey: f.EventKey, Status: status, Severity: "SEV2", Target: tokenMeterNoticeTarget, Kind: "input", CreatedAt: at, ExpiresAt: at + 3600, SentAt: at, PayloadJSON: `{"SummaryJSON":"{\"correlated\":3}"}`}
		if e := m.storeDB.Create(&n).Error; e != nil {
			t.Fatal(e)
		}
	}
	g := seedTokenScopeFinding(t, m, 4, at+1, 12, "old-epoch", "model", "second-group", "correlated", 10, true)
	// A cross-group hit also encounters still-unreassessed sibling groups.
	if e := m.stageTokenMeterEvents(t.Context(), at+2, false); e != nil {
		t.Fatal(e)
	}
	var sent, paused TokenMeterNotice
	if e := m.storeDB.First(&sent, "id='legacy-sent'").Error; e != nil {
		t.Fatal(e)
	}
	if e := m.storeDB.First(&paused, "id='legacy-paused'").Error; e != nil {
		t.Fatal(e)
	}
	if sent.Status != "sent" || sent.EventKey != tokenMeterNoticeWindow(g).EventKey || paused.Status != "superseded" {
		t.Fatal("legacy cooldown/paused migration failed")
	}
	var rows int64
	if e := m.storeDB.Model(&TokenMeterNotice{}).Count(&rows).Error; e != nil || rows != 2 {
		t.Fatal("new window ignored old cooldown", e)
	}
	var oldEvent TokenMeterEvent
	if e := m.storeDB.First(&oldEvent, "event_key=?", legacy.EventKey).Error; e != nil || oldEvent.Status != "active" {
		t.Fatal("historical detail drilldown lost", e)
	}
	t.Log("legacy detail key retained; pending old notice superseded; sent cooldown honored for new window")
}
