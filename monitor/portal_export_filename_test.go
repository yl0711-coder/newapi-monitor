package monitor

import (
	"testing"
	"time"
)

func TestPortalExportFilename(t *testing.T) {
	for _, v := range []struct {
		account, domain string
		filtered        bool
		want            string
	}{
		{"示例", "", false, "示例-使用日志-20261230.zip"},
		{"示例", "", true, "示例-使用日志-20261230-筛选.zip"},
		{"a/b", portalHKDomain, true, "a_b-使用日志-20261230-apibridge-筛选.zip"},
		{"示例", portalMainDomain, false, "示例-使用日志-20261230-nexusapi.zip"},
		{"一二三四五六七八九十一二三四五六七八九 某公司", "", false, "一二三四五六七八九十一二三四五六七八九-使用日志-20261230.zip"},
	} {
		if got := portalExportFilename(v.account, "使用日志", "20261230", v.domain, v.filtered, ".zip"); got != v.want {
			t.Fatal(got)
		}
	}
	day := time.Date(2026, 12, 25, 0, 0, 0, 0, usageCST).Unix()
	if got := portalExportSpan(day, day+7*86400); got != "20261225-20261231" {
		t.Fatal(got)
	}
	for key, want := range map[string]string{"day:2026-12-30": "20261230", "week:2026-12-21": "20261221-20261227", "month:2026-11": "202611",
		"quarter:2026-Q3": "2026Q3", "half:2026-H1": "2026上半年", "half:2025-H2": "2025下半年", "year:2025": "2025"} {
		p, err := parseBillPeriod(key, time.Date(2026, 12, 31, 12, 0, 0, 0, usageCST))
		if got := portalExportPeriod(p); err != nil || got != want {
			t.Fatal(key, got, err)
		}
	}
}
