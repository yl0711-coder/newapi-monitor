package monitor

import (
	"context"
	"encoding/json"
	"fmt"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Evidence is constructed from business fields, never request/response text.
type acSummary struct {
	Label   string
	From    int64
	Lines   []string
	Binding string       `json:",omitempty"`
	Token   *acCandidate `json:",omitempty"`
}

func acEvidence(label string, from int64, lines []string) string {
	return wbJSON(acSummary{Label: label, From: from, Lines: lines})
}
func acRevision(f []acFact) int64 {
	v, _ := strconv.ParseInt(wbDigest("ac/facts", wbJSON(f))[:15], 16, 64)
	return v
}
func acCompanyKind(kind string) bool {
	return kind == "stability" || kind == "spend" || kind == "balance"
}

// The dispatch proof contains internal publication and ownership keys.
// Only the allowlisted summary is returned by the browser APIs.
func acViewEvidence(data string) string {
	if !strings.HasPrefix(data, "{") {
		return data
	}
	var v acSummary
	if json.Unmarshal([]byte(data), &v) != nil || v.Label == "" {
		return "证据无法解析"
	}
	v.Token = nil
	v.Binding = ""
	return wbJSON(v)
}
func acSummaryText(data string) string {
	var d acSummary
	if json.Unmarshal([]byte(data), &d) != nil || d.Label == "" {
		return "请登录查看当前状态"
	}
	text := d.Label
	if d.From > 0 {
		text += " · 自 " + time.Unix(d.From, 0).In(cstLocation).Format(time.DateTime)
	}
	if len(d.Lines) > 0 {
		text += "\n" + strings.Join(d.Lines, "\n")
	}
	return text
}
func acZoneBody(events []acEvent) string {
	var b strings.Builder
	if len(events) > 0 && events[0].Kind == "token" {
		fmt.Fprintf(&b, "涉及 %d 笔异常候选消费，需复核。\n", len(events))
	}
	for _, e := range events {
		fact := acSummaryText(e.Evidence)
		if e.Status == "recovered" {
			fact = "本期不再命中 · " + fact
		}
		if e.Kind != "token" && e.Trigger != "" && e.Trigger != e.Evidence && e.Status == "active" {
			fmt.Fprintf(&b, "首次判据 %s\n", acSummaryText(e.Trigger))
		}
		fmt.Fprintf(&b, "%s\n北京时间截至 %s · 事件 %s\n", fact, time.Unix(e.Through, 0).In(cstLocation).Format(time.DateTime), e.ID)
	}
	return b.String() + "各项独立判断，可能涉及同一消费或错误。请登录 Monitor 查看详情 /#tab=alert-center&view=events"
}

func (m *Monitor) acStability(ctx context.Context, now time.Time) acBatch {
	from, to, _ := customerHealthDayRange(now)
	_, target := customerHealthSourceRange(now)
	state := m.customerHealthCollectionStatusWithContext(ctx, from, target)
	end := min(state.ThroughTs, state.TargetTs, to)
	if !state.MetricsAvailable || end <= from || end > now.Unix() || state.TargetTs-end > 120 {
		return acBatch{Status: "稳定性指标未就绪或已滞后"}
	}
	companies, err := m.customerHealthCompanies(ctx)
	if err != nil {
		return acBatch{Status: "公司名单读取失败"}
	}
	usage, err := m.customerHealthUsage(ctx, from, end)
	if err != nil || !usage.policyReady {
		return acBatch{Status: "稳定性指标尚未完整"}
	}
	b := acBatch{Status: "ok", Through: end}
	for _, company := range companies {
		row := buildCustomerHealthRow(company, usage, &customerHealthProblemIndex{})
		f := acStabilityFact(row, from, end)
		if f.Unknown {
			b.Status = "partial"
		}
		b.Facts = append(b.Facts, f)
	}
	return b
}
func acStabilityFact(row CustomerHealthRow, from, end int64) acFact {
	f := acFact{Subject: fmt.Sprintf("公司 %d", row.GroupID), Membership: customerHealthMembershipFingerprint([]customerHealthCompany{{members: row.Members}}), Through: end, Stamp: end}
	if !row.MetricsReady || row.Total <= 0 || row.StabilityPct == nil || len(row.Members) == 0 {
		f.Unknown = true
		return f
	}
	f.Hit = *row.StabilityPct < customerHealthRedThreshold
	f.Evidence = acCompanyEvidence(row, "stability", fmt.Sprintf("%s · %s · 稳定性 %.6g%%，标红阈值低于 90%%，共 %d 条", f.Subject, acSafeName(row.Company), *row.StabilityPct, row.Total), from)
	return f
}
func acZoneMoney(r acRule, row CustomerHealthRow, f acFact) acFact {
	title := f.Subject + " · " + acSafeName(row.Company)
	if r.Kind == "spend" {
		p := row.SpendPattern
		if p.Low != f.Hit {
			f.Unknown = true
			return f
		}
		f.Evidence = acCompanyEvidence(row, r.Kind, fmt.Sprintf("%s · 同期净消耗 %.4f USD，预警下限 %.4f USD", title, *p.TodayUSD, *p.LowerUSD), customerHealthDayStart(f.Through))
		return f
	}
	b := row.CompanyBalance
	if b.Members != len(row.Members) || b.VerifiedMembers != b.Members || b.VerifiedUSD == nil {
		f.Unknown = true
		return f
	}
	f.Hit = b.State == "low"
	daily := new(big.Rat).Quo(customerDailyMedian(row.SpendPattern), big.NewRat(quotaPerUSD, 1))
	half := new(big.Rat).Quo(daily, big.NewRat(2, 1))
	amount := new(big.Rat).SetFrac(&b.quota, big.NewInt(quotaPerUSD))
	f.Evidence = acCompanyEvidence(row, r.Kind, fmt.Sprintf("%s · 余额 %s USD，典型全天 %s USD，50%% 为 %s USD，严格低于时报警", title, amount.FloatString(6), daily.FloatString(7), half.FloatString(8)), 0)
	return f
}

func acCleared(r acRule, s acState, through int64) acFact {
	text := "完整窗口已无命中"
	if r.Zone != "" {
		if r.Group == "rank" {
			text = "已退出默认首屏前列，不表示故障已解决"
		}
		if r.Kind == "pause" {
			text = "本次正式建议中不再要求暂停"
		}
		text = acEvidence(s.Subject+" · "+text, 0, nil)
	}
	return acFact{Subject: s.Subject, Through: through, Stamp: through, Evidence: text}
}

func acCompanyEvidence(row CustomerHealthRow, kind, label string, from int64) string {
	return wbJSON(acSummary{Label: label, From: from, Binding: acRosterBinding(row, kind)})
}
func acRosterBinding(row CustomerHealthRow, kind string) string {
	ids := make([]string, 0, len(row.Members))
	for _, member := range row.Members {
		ids = append(ids, fmt.Sprintf("%d/%d", member.UserID, member.AddedAt))
	}
	slices.Sort(ids)
	if kind == "balance" {
		ids = append(ids, strconv.FormatInt(row.BalanceRevision, 10))
	}
	return wbDigest("ac/company", ids...)
}
