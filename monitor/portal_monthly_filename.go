package monitor

import (
	"strings"
	"time"
	"unicode"
)

// Only the downloaded file name is normalized. Account names in immutable bills
// and evidence are never rewritten. Keep this policy aligned with the browser
// helper and its shared synthetic test cases.
func monthlyBillFilename(account, month string) string {
	if _, err := time.Parse("2006-01", month); err != nil || len(month) != 7 {
		return ""
	}
	return "NexusAPI-" + billFilenameAccount(account) + "-月度账单-" + month + ".xlsx"
}

// periodBillFilename names a bill of another period, e.g.
// NexusAPI-组织-周账单-2026-12-07至2026-12-13.xlsx.
func periodBillFilename(account string, p billPeriod) string {
	value := p.value
	if p.kind.id == "week" {
		value += "至" + p.end.AddDate(0, 0, -1).Format("2006-01-02")
	}
	return "NexusAPI-" + billFilenameAccount(account) + "-" + p.kind.name + "-" + value + ".xlsx"
}

func billFilenameAccount(account string) string {
	name := strings.Map(func(r rune) rune {
		if r < 32 || r >= 0x7f && r <= 0x9f || strings.ContainsRune(`<>:"/\|?*`, r) ||
			r >= 0x202a && r <= 0x202e || r >= 0x2066 && r <= 0x2069 || r == 0xfeff {
			return '_'
		}
		if unicode.IsSpace(r) {
			return ' '
		}
		return r
	}, account)
	name = strings.Trim(strings.Join(strings.Fields(name), " "), ". ")
	runes := []rune(name)
	if len(runes) > 48 {
		name = string(runes[:48])
	}
	name = strings.TrimRight(name, ". ")
	if name == "" {
		name = "组织"
	}
	return name
}
