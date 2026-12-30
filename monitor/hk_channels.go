package monitor

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

// hkChannelsStale is several missed hourly channel lists.
const hkChannelsStale = 3 * time.Hour

const (
	hkStatusUnknown   = -1
	hkUnmatchedKey    = "hk:unmatched"
	hkUnmatchedDomain = "香港站未识别上游"
)

// hkChannelSummary holds the Hong Kong totals of the channel page. They are
// never added to a main-site total.
type hkChannelSummary struct {
	Available     bool                `json:"available"`
	Message       string              `json:"message,omitempty"`
	Usage         ChannelUsageMetrics `json:"usage"`
	LastSuccessAt int64               `json:"last_success_at"`
	ChannelsAt    int64               `json:"channels_at"`
}

type hkChannelFacts struct {
	channels []siteusage.ChannelInfo
	at       int64
	usage    []siteusage.ChannelUsage
	sync     siteusage.SyncState
}

func (m *Monitor) readHKChannelFacts(ctx context.Context, from, to int64) (hkChannelFacts, error) {
	var f hkChannelFacts
	db, store, err := openHKUsageReader(ctx, m.hkUsageDB)
	if err != nil {
		return f, err
	}
	defer db.Close()
	if f.channels, f.at, err = store.ReadChannels(ctx, siteusage.HongKongSite); err != nil {
		return f, err
	}
	if f.sync, err = store.ReadSync(ctx, siteusage.HongKongSite); err != nil {
		return f, err
	}
	f.usage, err = store.ReadChannelUsage(ctx, siteusage.HongKongSite, from, to)
	return f, err
}

// addHKChannels places the Hong Kong channels under the upstream they share
// with the main site. A failure here only marks the Hong Kong part unavailable;
// the main-site report is already complete.
func (m *Monitor) addHKChannels(ctx context.Context, report *ChannelManagementReport, now time.Time) {
	if m.hkUsageDB == "" {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	report.HK = &hkChannelSummary{Message: "香港站渠道数据暂时无法读取，以下只有主站"}
	facts, err := m.readHKChannelFacts(ctx, report.Meta.FromTs, report.Meta.ToTs)
	if err != nil {
		slog.Warn("香港站渠道数据读取失败", "err", err)
		return
	}
	aliases, err := loadChannelDomainAliases(ctx, m.storeDB)
	if err != nil {
		slog.Warn("香港站渠道读取域名归并失败", "err", err)
		return
	}
	byDomain, total := hkChannelsByDomain(facts, aliases)
	extra := mergeHKChannels(report, byDomain)
	if len(extra) > 0 {
		m.fillHKOnlyAccounts(ctx, extra, now.Unix())
		for _, d := range extra {
			report.Domains = append(report.Domains, *d)
		}
	}
	report.HK = &hkChannelSummary{Available: true, Usage: hkChannelUsage(total), Message: hkChannelMessage(facts, now),
		LastSuccessAt: facts.sync.LastSuccessAt, ChannelsAt: facts.at}
}

func hkChannelMessage(f hkChannelFacts, now time.Time) string {
	if v := hkSyncView(f.sync, now); v.Level != "ok" {
		return "香港站用量：" + v.Message
	}
	if f.at == 0 {
		return "香港站渠道的状态和上游地址尚未同步，暂时无法归到对应上游"
	}
	if now.Sub(time.Unix(f.at, 0)) > hkChannelsStale {
		return "香港站渠道的状态和上游地址超过 3 小时没有更新，可能不是最新"
	}
	return ""
}

func hkChannelUsage(t siteusage.Totals) ChannelUsageMetrics {
	u := hkMoney(t)
	return ChannelUsageMetrics{Requests: u.Requests, Tokens: u.Tokens, CostUSD: u.CostUSD}
}

func addHKTotals(a *siteusage.Totals, b siteusage.Totals) {
	a.Requests += b.Requests
	a.Quota += b.Quota
	a.PromptTokens += b.PromptTokens
	a.CompletionTokens += b.CompletionTokens
}

// hkChannelsByDomain joins the channel list with the usage in range. A channel
// with usage but no list entry was deleted before the first list, or, when no
// list exists yet, has an unknown state; its usage is always kept.
func hkChannelsByDomain(f hkChannelFacts, aliases map[string]string) (map[string][]ChannelManagementChannel, siteusage.Totals) {
	type build struct {
		ch    ChannelManagementChannel
		usage siteusage.Totals
	}
	all := map[int64]*build{}
	domainOf := map[int64]string{}
	for _, c := range f.channels {
		all[c.ID] = &build{ch: ChannelManagementChannel{ID: int(c.ID), Name: strings.TrimSpace(c.Name), Host: c.Host, Status: c.Status, Current: c.DeletedAt == 0, Groups: []ChannelManagementGroup{}}}
		domainOf[c.ID] = channelDomainWithAlias(aliases, normalizeChannelBaseDomain(c.Host))
	}
	var total siteusage.Totals
	for _, u := range f.usage {
		b := all[u.ChannelID]
		if b == nil {
			b = &build{ch: ChannelManagementChannel{ID: int(u.ChannelID), Name: strings.TrimSpace(u.Name), Status: hkStatusUnknown, Current: f.at == 0}}
			all[u.ChannelID] = b
		}
		name := strings.TrimSpace(u.Group)
		if name == "" {
			name = "未标记服务分组"
		}
		b.ch.Groups = append(b.ch.Groups, ChannelManagementGroup{Name: name, Usage: hkChannelUsage(u.Totals)})
		addHKTotals(&b.usage, u.Totals)
		addHKTotals(&total, u.Totals)
	}
	out := map[string][]ChannelManagementChannel{}
	for id, b := range all {
		if !b.ch.Current && len(b.ch.Groups) == 0 {
			continue // deleted and unused in this range
		}
		if b.ch.Name == "" {
			b.ch.Name = fmt.Sprintf("渠道 #%d", id)
		}
		b.ch.Usage = hkChannelUsage(b.usage)
		out[domainOf[id]] = append(out[domainOf[id]], b.ch)
	}
	for _, list := range out {
		sort.Slice(list, func(i, j int) bool { return list[i].ID < list[j].ID })
	}
	return out, total
}

func hkChannelsInUse(list []ChannelManagementChannel) bool {
	for _, ch := range list {
		if ch.Current && ch.Status != 2 {
			return true
		}
	}
	return false
}

// mergeHKChannels fills existing upstreams and returns those the main site
// does not have at all.
func mergeHKChannels(report *ChannelManagementReport, byDomain map[string][]ChannelManagementChannel) []*ChannelManagementDomain {
	for i := range report.Domains {
		d := &report.Domains[i]
		list, ok := byDomain[d.Domain]
		if !ok || !d.Configured {
			continue
		}
		delete(byDomain, d.Domain)
		d.HKChannels = list
		if hkChannelsInUse(list) {
			d.ManuallyDisabled = false
		}
	}
	groups := append([]string(nil), report.Filters.Groups...)
	for _, d := range report.Domains {
		groups = append(groups, hkGroupNames(d.HKChannels)...)
	}
	var extra []*ChannelManagementDomain
	for domain, list := range byDomain {
		d := &ChannelManagementDomain{Key: "hk:" + domain, Domain: domain, HKOnly: true, HKChannels: list,
			ManuallyDisabled: hkAllDisabled(list), FinanceGroups: []ChannelManagementFinanceGroup{},
			Groups: []ChannelManagementGroup{}, Vendors: []ChannelManagementVendor{}}
		if domain == "" {
			d.Key, d.Domain = hkUnmatchedKey, hkUnmatchedDomain
		} else {
			report.Filters.Domains = append(report.Filters.Domains, domain)
		}
		groups = append(groups, hkGroupNames(list)...)
		extra = append(extra, d)
	}
	sort.Slice(extra, func(i, j int) bool { return extra[i].Key < extra[j].Key })
	report.Filters.Domains = sortedUnique(report.Filters.Domains)
	report.Filters.Groups = sortedUnique(groups)
	return extra
}

func hkAllDisabled(list []ChannelManagementChannel) bool {
	current := 0
	for _, ch := range list {
		if ch.Current {
			current++
		}
	}
	return current > 0 && !hkChannelsInUse(list)
}

func hkGroupNames(list []ChannelManagementChannel) []string {
	var out []string
	for _, ch := range list {
		for _, g := range ch.Groups {
			out = append(out, g.Name)
		}
	}
	return out
}

// fillHKOnlyAccounts attaches an account that is configured although no
// main-site channel uses it (for example the target of a domain alias).
func (m *Monitor) fillHKOnlyAccounts(ctx context.Context, extra []*ChannelManagementDomain, now int64) {
	accounts, err := m.loadChannelUpstreamViews(ctx)
	if err != nil {
		slog.Warn("香港站渠道读取上游账户失败", "err", err)
		return
	}
	assessments, err := m.upstreamBalanceAssessments(ctx, now, accounts, m.loadAlertConfig())
	if err != nil {
		slog.Warn("香港站渠道计算余额可用天数失败", "err", err)
	}
	for _, d := range extra {
		account, ok := accounts[d.Domain]
		if !ok {
			continue
		}
		if a, ok := assessments[d.Domain]; ok {
			account.Assessment = &a
		}
		d.Upstream = account
	}
}

// hkActiveUpstreamDomains lists upstreams the Hong Kong site can still use. On
// a read failure it returns none, which keeps the main-site alert behavior.
func (m *Monitor) hkActiveUpstreamDomains(ctx context.Context) map[string]bool {
	out := map[string]bool{}
	if m.hkUsageDB == "" {
		return out
	}
	db, store, err := openHKUsageReader(ctx, m.hkUsageDB)
	if err != nil {
		slog.Warn("读取香港站渠道状态失败，余额预警仅按主站渠道判断", "err", err)
		return out
	}
	defer db.Close()
	channels, _, err := store.ReadChannels(ctx, siteusage.HongKongSite)
	if err != nil {
		slog.Warn("读取香港站渠道状态失败，余额预警仅按主站渠道判断", "err", err)
		return out
	}
	aliases, err := loadChannelDomainAliases(ctx, m.storeDB)
	if err != nil {
		slog.Warn("读取域名归并失败，余额预警仅按主站渠道判断", "err", err)
		return out
	}
	for _, c := range channels {
		if domain := channelDomainWithAlias(aliases, normalizeChannelBaseDomain(c.Host)); domain != "" && c.DeletedAt == 0 && c.Status != 2 {
			out[domain] = true
		}
	}
	return out
}
