package monitor

// Bills of a domain must survive an account replacement. The identity change
// archives the previous account's hours and clears the live table; the new
// account normally knows nothing about older dates, and its history run would
// publish those dates as verified zero spend. This file keeps the previous
// account's closed hours in the live table, marked by source kind, and lets a
// root operator restore domains whose switch happened before this existed.
//
// Rules: a non-zero answer from the current account always wins; a zero or
// absent one never erases spend the previous account had billed. Readers
// only accept rows of the account's current provider, so a carried row takes
// that provider; its original stays untouched in channel_upstream_usage_archives.

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	upstreamUsageSourcePreviousAccount = "previous_account"
	upstreamCarryoverReceiptPrefix     = "previous_account:"
)

var errUpstreamCarryoverRefused = errors.New("该上游不能恢复旧账户账单")

type upstreamCarryoverInput struct {
	Domain         string `json:"domain"`
	ExpectedDigest string `json:"expected_digest"`
}

type upstreamCarryoverDayView struct {
	Day          string  `json:"day"`
	MissingHours int     `json:"missing_hours"`
	ZeroedHours  int     `json:"zeroed_hours"`
	Requests     int64   `json:"requests"`
	Tokens       int64   `json:"tokens"`
	CostUSD      float64 `json:"cost_usd"`
}

type upstreamCarryoverView struct {
	Domain       string                     `json:"domain"`
	Provider     string                     `json:"provider"`
	Hours        int                        `json:"hours"`
	Requests     int64                      `json:"requests"`
	CostUSD      float64                    `json:"cost_usd"`
	SkippedHours int                        `json:"skipped_hours"`
	Digest       string                     `json:"digest,omitempty"`
	Applied      bool                       `json:"applied"`
	Days         []upstreamCarryoverDayView `json:"days"`

	epoch string
	rows  []ChannelUpstreamUsageHour
}

func upstreamUsageHourHasSpend(row ChannelUpstreamUsageHour) bool {
	return row.Requests != 0 || row.Tokens != 0 || row.Quota != 0 || row.CostUSD != 0
}

func upstreamCarryoverSupported(account ChannelUpstreamAccount) bool {
	switch account.Provider {
	case upstreamProviderNewAPI, upstreamProviderSub2API, upstreamProviderOrion:
		return upstreamUsageGranularity(account.Provider, account.UsageAdapter) == "hour"
	}
	return false
}

// carriedUpstreamUsageHour converts one archived hour. Daily buckets and
// amounts that cannot be trusted as USD are refused rather than guessed.
func carriedUpstreamUsageHour(old ChannelUpstreamUsageArchive, provider string) (ChannelUpstreamUsageHour, bool) {
	if old.HourTs%3600 != 0 || old.BucketSeconds <= 0 || old.BucketSeconds > 3600 || old.SourceKind == upstreamUsageSourceUnitBoundary ||
		old.Requests < 0 || old.Tokens < 0 || old.CostUSD < 0 || math.IsNaN(old.CostUSD) || math.IsInf(old.CostUSD, 0) ||
		(old.Quota != 0 && old.CostUSD == 0) {
		return ChannelUpstreamUsageHour{}, false
	}
	row := ChannelUpstreamUsageHour{
		Domain: old.Domain, HourTs: old.HourTs, BucketSeconds: old.BucketSeconds, Provider: provider,
		SourceKind: upstreamUsageSourcePreviousAccount, Provisional: old.Provisional, Requests: old.Requests, Tokens: old.Tokens,
		Quota: old.Quota, CostUSD: old.CostUSD, UnitPerUSD: old.UnitPerUSD, FetchedAt: old.FetchedAt,
	}
	// Unit-based readers re-derive cost from quota/unit. Keep the original
	// evidence when it proves the amount, otherwise state the USD face value.
	if !validUpstreamEconomicUnit(row.UnitPerUSD) || math.Abs(row.Quota/row.UnitPerUSD-row.CostUSD) > math.Max(1e-9, row.CostUSD*1e-9) {
		row.Quota, row.UnitPerUSD = row.CostUSD, 1
	}
	return row, true
}

// planUpstreamCarryover picks, per hour, the newest archived bill with spend
// (else the newest one) and keeps it when the live hour is absent or zero.
func planUpstreamCarryover(db *gorm.DB, account ChannelUpstreamAccount) (upstreamCarryoverView, error) {
	view := upstreamCarryoverView{Domain: account.Domain, Provider: account.Provider, Days: []upstreamCarryoverDayView{}, epoch: newAPIUpstreamAccountEpoch(account)}
	var archived []ChannelUpstreamUsageArchive
	if err := db.Where("domain = ? AND archive_reason = ?", account.Domain, upstreamArchiveReasonIdentityChange).
		Order("hour_ts ASC,archived_at ASC,id ASC").Find(&archived).Error; err != nil {
		return view, err
	}
	var live []ChannelUpstreamUsageHour
	if err := db.Where("domain = ?", account.Domain).Find(&live).Error; err != nil {
		return view, err
	}
	liveByHour := make(map[int64]ChannelUpstreamUsageHour, len(live))
	daily := map[int64]bool{}
	for _, row := range live {
		liveByHour[row.HourTs] = row
		if row.BucketSeconds > 3600 {
			daily[cstDayStart(row.HourTs)] = true
		}
	}
	best := make(map[int64]ChannelUpstreamUsageHour)
	skipped := map[int64]bool{}
	for _, old := range archived {
		if old.Provisional && old.Requests == 0 && old.Tokens == 0 && old.Quota == 0 && old.CostUSD == 0 {
			continue // an unfinished empty hour proves nothing
		}
		row, ok := carriedUpstreamUsageHour(old, account.Provider)
		if !ok || daily[cstDayStart(old.HourTs)] {
			skipped[old.HourTs] = true
			continue
		}
		if chosen, found := best[old.HourTs]; !found || upstreamUsageHourHasSpend(row) || !upstreamUsageHourHasSpend(chosen) {
			best[old.HourTs] = row
		}
	}
	for hour, row := range best {
		delete(skipped, hour)
		current, present := liveByHour[hour]
		if present && (upstreamUsageHourHasSpend(current) || !upstreamUsageHourHasSpend(row)) {
			continue
		}
		view.rows = append(view.rows, row)
	}
	view.SkippedHours = len(skipped)
	sort.Slice(view.rows, func(i, j int) bool { return view.rows[i].HourTs < view.rows[j].HourTs })
	for _, row := range view.rows {
		day := time.Unix(row.HourTs, 0).In(cstLocation).Format("2006-01-02")
		if len(view.Days) == 0 || view.Days[len(view.Days)-1].Day != day {
			view.Days = append(view.Days, upstreamCarryoverDayView{Day: day})
		}
		d := &view.Days[len(view.Days)-1]
		if _, present := liveByHour[row.HourTs]; present {
			d.ZeroedHours++
		} else {
			d.MissingHours++
		}
		if err := addEconomicsInt64(&d.Requests, row.Requests); err != nil {
			return view, err
		}
		if err := addEconomicsInt64(&d.Tokens, row.Tokens); err != nil {
			return view, err
		}
		if err := addEconomicsInt64(&view.Requests, row.Requests); err != nil {
			return view, err
		}
		d.CostUSD += row.CostUSD
		view.CostUSD += row.CostUSD
	}
	view.Hours = len(view.rows)
	if view.Hours == 0 {
		return view, nil
	}
	canonical, err := json.Marshal(struct {
		Epoch string
		Rows  []ChannelUpstreamUsageHour
	}{view.epoch, view.rows})
	if err != nil {
		return view, err
	}
	sum := sha256.Sum256(canonical)
	view.Digest = hex.EncodeToString(sum[:])
	return view, nil
}

func writeUpstreamCarryoverTx(tx *gorm.DB, view upstreamCarryoverView) error {
	if len(view.rows) == 0 {
		return nil
	}
	return tx.Clauses(clause.OnConflict{Columns: []clause.Column{{Name: "domain"}, {Name: "hour_ts"}}, UpdateAll: true}).
		CreateInBatches(view.rows, 200).Error
}

// carryUpstreamUsageAfterIdentityChangeTx runs inside the identity change,
// after the previous account was archived and the live hours were cleared.
func carryUpstreamUsageAfterIdentityChangeTx(tx *gorm.DB, account ChannelUpstreamAccount) error {
	if !upstreamCarryoverSupported(account) {
		return nil
	}
	view, err := planUpstreamCarryover(tx, account)
	if err != nil {
		return fmt.Errorf("计算旧账户账单延续: %w", err)
	}
	if err := writeUpstreamCarryoverTx(tx, view); err != nil {
		return fmt.Errorf("延续旧账户账单: %w", err)
	}
	return nil
}

// retainPreviousAccountSpend keeps carried spend when the current account
// answers zero for the same time. It returns the hours to publish and the
// retained rows' original fetch times.
func retainPreviousAccountSpend(existing, incoming []ChannelUpstreamUsageHour) ([]ChannelUpstreamUsageHour, map[int64]int64) {
	carried := make(map[int64]ChannelUpstreamUsageHour)
	for _, old := range existing {
		if old.SourceKind == upstreamUsageSourcePreviousAccount && upstreamUsageHourHasSpend(old) {
			carried[old.HourTs] = old
		}
	}
	if len(carried) == 0 {
		return incoming, nil
	}
	retained := make(map[int64]int64)
	out := make([]ChannelUpstreamUsageHour, 0, len(incoming))
	for _, hour := range incoming {
		end := hour.HourTs + max(hour.BucketSeconds, 1)
		var kept []ChannelUpstreamUsageHour
		for ts, old := range carried {
			if ts >= hour.HourTs && ts < end {
				kept = append(kept, old)
				delete(carried, ts)
			}
		}
		if len(kept) == 0 || upstreamUsageHourHasSpend(hour) {
			out = append(out, hour)
			continue
		}
		sort.Slice(kept, func(i, j int) bool { return kept[i].HourTs < kept[j].HourTs })
		for _, old := range kept {
			out = append(out, old)
			retained[old.HourTs] = old.FetchedAt
		}
	}
	// Hours the answer did not mention at all are absent, not zero.
	for ts, old := range carried {
		out = append(out, old)
		retained[ts] = old.FetchedAt
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].HourTs < out[j].HourTs })
	return out, retained
}

func (m *Monitor) runUpstreamCarryover(ctx context.Context, domain, expectedDigest, actor string, apply bool) (upstreamCarryoverView, error) {
	domain, actor = strings.ToLower(strings.TrimSpace(domain)), strings.TrimSpace(actor)
	if domain == "" || (apply && (actor == "" || len(expectedDigest) != 64)) {
		return upstreamCarryoverView{}, fmt.Errorf("%w：缺少域名、预览摘要或操作人", errUpstreamCarryoverRefused)
	}
	release, ok := m.upstreamAccountGate(domain).tryAcquireNow()
	if !ok {
		return upstreamCarryoverView{}, errUpstreamAccountBusy
	}
	defer release()
	var view upstreamCarryoverView
	load := func(db *gorm.DB) error {
		var account ChannelUpstreamAccount
		if err := db.First(&account, "domain = ?", domain).Error; err != nil {
			return err
		}
		if !upstreamCarryoverSupported(account) {
			return fmt.Errorf("%w：当前账户不是按小时出账的类型", errUpstreamCarryoverRefused)
		}
		var err error
		view, err = planUpstreamCarryover(db, account)
		return err
	}
	if !apply {
		return view, load(m.storeDB.WithContext(ctx))
	}
	err := m.queuedWriteStore().WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := load(tx); err != nil {
			return err
		}
		if view.Digest == "" || subtle.ConstantTimeCompare([]byte(view.Digest), []byte(expectedDigest)) != 1 {
			return errUpstreamHistoricalDayConflict
		}
		if err := writeUpstreamCarryoverTx(tx, view); err != nil {
			return err
		}
		return createUpstreamCarryoverReceiptsTx(tx, view, actor, time.Now().Unix())
	})
	if err != nil {
		return upstreamCarryoverView{}, err
	}
	view.Applied = true
	slog.Info("previous upstream account bills restored", "domain", domain, "hours", view.Hours, "actor", actor)
	return view, nil
}

func createUpstreamCarryoverReceiptsTx(tx *gorm.DB, view upstreamCarryoverView, actor string, now int64) error {
	receipts := make([]ChannelUpstreamHistoricalRepair, 0, len(view.Days))
	for _, day := range view.Days {
		dayTs, _, err := parseClosedHistoricalDay(day.Day, time.Now())
		if err != nil {
			return fmt.Errorf("%w：%s", errUpstreamCarryoverRefused, err.Error())
		}
		receipts = append(receipts, ChannelUpstreamHistoricalRepair{
			Domain: view.Domain, DayTs: dayTs, Provider: view.Provider, SourceEpoch: view.epoch,
			Adapter: upstreamCarryoverReceiptPrefix + view.Provider, Digest: view.Digest,
			Requests: day.Requests, Tokens: day.Tokens, CostUSD: day.CostUSD, Actor: actor, CreatedAt: now,
		})
	}
	return tx.CreateInBatches(receipts, 100).Error
}

func (m *Monitor) serveUpstreamCarryover(c *gin.Context, apply bool) {
	if !m.cfg.UpstreamUsageSyncEnabled || !m.cfg.UpstreamUsageHistoryRepairEnabled || m.cfg.LocalSnapshotOnly {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "历史账单修复处于灰度关闭状态"})
		return
	}
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxChannelUpstreamBody)
	var input upstreamCarryoverInput
	if err := c.ShouldBindJSON(&input); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "请求格式无效"})
		return
	}
	if !upstreamHistoryRepairDomainAllowed(m.cfg, input.Domain) {
		c.JSON(http.StatusForbidden, gin.H{"error": "该上游不在历史账单修复白名单"})
		return
	}
	view, err := m.runUpstreamCarryover(c.Request.Context(), input.Domain, strings.TrimSpace(input.ExpectedDigest), c.GetString("uname"), apply)
	if err != nil {
		status := upstreamGapRepairHTTPStatus(err)
		if errors.Is(err, errUpstreamCarryoverRefused) {
			status = http.StatusConflict
		} else if status == http.StatusBadGateway {
			status = http.StatusInternalServerError
		}
		c.JSON(status, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, view)
}

func (m *Monitor) previewUpstreamCarryoverHandler(c *gin.Context) { m.serveUpstreamCarryover(c, false) }

func (m *Monitor) applyUpstreamCarryoverHandler(c *gin.Context) { m.serveUpstreamCarryover(c, true) }
