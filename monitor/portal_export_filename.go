package monitor

import (
	"strings"
	"time"
)

// Files of the export center are named
//
//	<customer>-<content>-<period>[-<domain>][-筛选].<ext>
//
// The domain is given when the file covers only one of the customer's two, and
// 筛选 when filters left records out, so that a part is not taken for the whole.
// When and with which filters it was made is shown in the export center.
func portalExportFilename(account, content, period, domain string, filtered bool, ext string) string {
	name := []rune(billFilenameAccount(account))
	name = name[:min(len(name), 20)]
	out := strings.TrimRight(string(name), ". ") + "-" + content + "-" + period
	if domain != "" {
		out += "-" + strings.TrimSuffix(domain, ".link")
	}
	if filtered {
		out += "-筛选"
	}
	return out + ext
}

func portalExportDay(ts int64) string { return time.Unix(ts, 0).In(usageCST).Format("20060102") }

// portalExportSpan writes the days of [start, end): 20261230 or 20261225-20261231.
func portalExportSpan(start, end int64) string {
	from, to := portalExportDay(start), portalExportDay(end-1)
	if from == to {
		return from
	}
	return from + "-" + to
}

func portalExportPeriod(p billPeriod) string {
	switch p.kind.id {
	case "day", "week":
		return portalExportSpan(p.start.Unix(), p.end.Unix())
	case "half":
		return strings.Replace(p.label(), "年", "", 1) // 2026上半年
	}
	return strings.ReplaceAll(p.value, "-", "") // 202611, 2026Q3, 2025
}
