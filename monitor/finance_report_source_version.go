package monitor

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	"gorm.io/gorm"
)

// financeReportSourceFingerprint is deliberately built from local publication
// ledgers and sync-control rows. It never reads production NewAPI, an upstream
// provider, or AWS. Small per-hour/per-bucket content proofs also catch
// same-total corrections; interval sums alone cannot identify those changes.
func (m *Monitor) financeReportSourceFingerprint(ctx context.Context, from, to int64) (string, error) {
	return m.financeReportSourceFingerprintForScope(ctx, from, to, true)
}

func (m *Monitor) financeReportPeriodSourceFingerprint(ctx context.Context, from, to int64) (string, error) {
	return m.financeReportSourceFingerprintForScope(ctx, from, to, false)
}

// writeFinanceChannelDomainBoundaries hashes the channel's domain at from and
// every in-interval boundary that actually changes it. A later retarget must
// not invalidate a pinned closed month; future observations are irrelevant.
func writeFinanceChannelDomainBoundaries(hash *financeSourceHasher, channelID int, lastDomain string, periods []FinanceChannelDomainPeriod, from, to int64) {
	_, _ = fmt.Fprintf(hash, "channel-domain|%d|%q\n", channelID, lastDomain)
	for _, period := range periods {
		domain := financeDomain(period.Domain)
		if period.FromHourTs > from && period.FromHourTs < to && domain != lastDomain {
			_, _ = fmt.Fprintf(hash, "channel-domain-boundary|%d|%d|%q\n", channelID, period.FromHourTs, domain)
			lastDomain = domain
		}
	}
}

func (m *Monitor) financeReportSourceFingerprintForScope(ctx context.Context, from, to int64, includeCUR bool) (string, error) {
	if m == nil || m.storeDB == nil {
		return "", fmt.Errorf("经营核算主库不可用")
	}
	if from < 0 || to <= from {
		return "", fmt.Errorf("经营核算事实版本区间无效")
	}
	hash := newFinanceSourceHasher(ctx)
	writeAggregate := func(db *gorm.DB, label, query string, args ...any) error {
		hash.section = label
		var row financeReportSourceAggregate
		if err := db.WithContext(ctx).Raw(query, args...).Scan(&row).Error; err != nil {
			return fmt.Errorf("读取%s版本: %w", label, err)
		}
		_, _ = fmt.Fprintf(hash, "%s|%d|%d|%d|%d|%d|%d|%d|%d\n", label,
			row.Rows, row.MaxUpdated, row.MetricA, row.MetricB, row.MetricC,
			row.MetricD, row.MetricE, row.MetricF)
		return nil
	}
	var accountRows []struct {
		Domain                 string
		Provider               string
		BaseURL                string
		UserID                 int64
		Account                string
		Enabled                bool
		UsageSyncEnabled       bool
		UsageAdapter           string
		UsageTailMode          string
		BalanceUnit            float64
		BalanceUnitPrevious    float64
		BalanceUnitEffectiveAt int64
		CredentialVersion      int
	}
	if err := m.storeDB.WithContext(ctx).Raw(`SELECT domain,provider,base_url,user_id,account,enabled,
		usage_sync_enabled,usage_adapter,usage_tail_mode,balance_unit,balance_unit_previous,
		balance_unit_effective_at,credential_version
		FROM channel_upstream_accounts ORDER BY domain`).Scan(&accountRows).Error; err != nil {
		return "", fmt.Errorf("读取上游账户配置版本: %w", err)
	}
	for _, row := range accountRows {
		// Account participates in the cost-evidence namespace even when a
		// metadata edit does not rotate credentials. Invalidate both report
		// and period caches on that edit; do not reuse old-account readiness.
		_, _ = fmt.Fprintf(hash, "upstream-account|%q|%q|%q|%d|%q|%t|%t|%q|%q|%.12g|%.12g|%d|%d\n",
			row.Domain, row.Provider, row.BaseURL, row.UserID, row.Account, row.Enabled, row.UsageSyncEnabled,
			row.UsageAdapter, row.UsageTailMode, row.BalanceUnit, row.BalanceUnitPrevious,
			row.BalanceUnitEffectiveAt, row.CredentialVersion)
	}
	hash.section = "channel-directory"
	attribution, err := loadFinanceChannelDomains(ctx, m.storeDB)
	if err != nil {
		return "", fmt.Errorf("读取渠道历史归属版本: %w", err)
	}
	var channelRows []struct {
		ID           int
		BaseDomain   string
		Status       int
		Groups       string
		Models       string
		EnabledSince int64
		DeletedAt    int64
	}
	if err := m.storeDB.WithContext(ctx).Raw(`SELECT id,base_domain,status,groups,models,enabled_since,deleted_at
		FROM channel_snaps ORDER BY id`).Scan(&channelRows).Error; err != nil {
		return "", fmt.Errorf("读取渠道目录版本: %w", err)
	}
	for _, row := range channelRows {
		if includeCUR {
			_, _ = fmt.Fprintf(hash, "channel|%d|%q|%d|%q|%q|%d|%d\n",
				row.ID, row.BaseDomain, row.Status, row.Groups, row.Models, row.EnabledSince, row.DeletedAt)
		}
		// A later retarget must not invalidate a pinned closed month. Runtime
		// enable/disable changes likewise do not change historical money.
		writeFinanceChannelDomainBoundaries(hash, row.ID, attribution.at(row.ID, from), attribution.periods[row.ID], from, to)
	}
	if includeCUR {
		hash.section = "upstream-activity-starts"
		// Coverage in a selected month also depends on whether each upstream
		// was active BEFORE that month. Without this dependency an unchanged
		// full-report cache can hide a gap revealed by historical backfill.
		starts, err := m.loadFinanceUpstreamActivityStarts(ctx, to)
		if err != nil {
			return "", err
		}
		_, _ = hash.Write([]byte("upstream-activity-starts|"))
		if err := json.NewEncoder(hash).Encode(starts); err != nil {
			return "", err
		}
	}

	mainAggregates := []struct {
		label string
		query string
		args  []any
	}{
		{
			label: "economics-manifest-ledger",
			query: `SELECT COUNT(*) rows, COALESCE(MAX(updated_at),0) max_updated,
				COALESCE(SUM(revision),0) metric_a,
				COALESCE(SUM(semantics_version),0) metric_b,
				0 metric_c, 0 metric_d, 0 metric_e, 0 metric_f
				FROM channel_economics_hour_manifest_current WHERE hour_ts>=? AND hour_ts<?`,
			args: []any{from, to},
		},
		{
			label: "economics-global-ledger",
			query: `SELECT COUNT(*) rows, COALESCE(MAX(updated_at),0) max_updated,
				COALESCE(SUM(unallocated_refund_records),0) metric_a,
				COALESCE(SUM(unallocated_refund_quota),0) metric_b,
				COALESCE(SUM(semantics_version),0) metric_c,
				0 metric_d, 0 metric_e, 0 metric_f
				FROM channel_economics_global_hour_facts WHERE hour_ts>=? AND hour_ts<?`,
			args: []any{from, to},
		},
	}
	hash.section = "hourly-coverage-proofs"
	if err := m.hashFinanceHourlyProofs(ctx, hash, from, to); err != nil {
		return "", err
	}
	hash.section = "upstream-usage-ledger"
	if err := m.hashFinanceUpstreamBillBuckets(ctx, hash, from, to); err != nil {
		return "", err
	}
	hash.section = "finance-version-ledger"
	if err := m.hashFinanceRechargeVersions(ctx, hash, to); err != nil {
		return "", err
	}
	for _, aggregate := range mainAggregates {
		if err := writeAggregate(m.storeDB, aggregate.label, aggregate.query, aggregate.args...); err != nil {
			return "", err
		}
	}

	hash.section = "internal-account-facts"
	factsDB := m.financeFactsReadStore()
	if factsDB == nil {
		_, _ = hash.Write([]byte("usage-facts|unavailable\n"))
	} else {
		// Hash the small internal-account ledger by primary key, not just totals:
		// a correction can move cost between channels without changing any sum.
		var internalState FinanceInternalAccountFactState
		if err := factsDB.WithContext(ctx).Limit(1).Find(&internalState).Error; err != nil {
			return "", fmt.Errorf("读取内部账号事实版本: %w", err)
		}
		stateStatus := internalState.Status
		if internalState.FailureStreak > 0 {
			// The report treats any current sync failure as incomplete even when
			// the persisted status has not changed yet. Cache validity must agree.
			stateStatus = "error"
		} else if (stateStatus == "caught_up" || stateStatus == "backfilling") && internalState.NextHourTs >= to {
			stateStatus = "range_complete"
		}
		_, _ = fmt.Fprintf(hash, "internal-state|%q|%q|%d|%d|%s\n",
			internalState.ConfigHash, internalState.SourceEpoch, internalState.StartHourTs,
			min(internalState.NextHourTs, to), stateStatus)
		rows, err := factsDB.WithContext(ctx).Model(&FinanceInternalAccountHourFact{}).
			Where("hour_ts>=? AND hour_ts<?", from, to).Order("hour_ts,user_id,channel_id,grp").Rows()
		if err != nil {
			return "", fmt.Errorf("读取内部账号金额版本: %w", err)
		}
		encoder := json.NewEncoder(hash)
		for rows.Next() {
			var row FinanceInternalAccountHourFact
			if err := factsDB.ScanRows(rows, &row); err != nil {
				_ = rows.Close()
				return "", err
			}
			if err := encoder.Encode(row); err != nil {
				_ = rows.Close()
				return "", err
			}
		}
		rowsErr := rows.Err()
		_ = rows.Close()
		if rowsErr != nil {
			return "", rowsErr
		}
		factsAggregates := []struct {
			label string
			query string
			args  []any
		}{
			{
				label: "finance-user-hours",
				query: `SELECT COUNT(*) rows, COALESCE(MAX(updated_at),0) max_updated,
					COALESCE(SUM(rows),0) metric_a, COALESCE(SUM(requests),0) metric_b,
					COALESCE(SUM(consume_quota),0) metric_c, COALESCE(SUM(refund_quota),0) metric_d,
					COALESCE(SUM(refund_records),0) metric_e,
					COALESCE(SUM(unattributed_records),0) metric_f
					FROM finance_user_hour_states WHERE hour_ts>=? AND hour_ts<?`,
				args: []any{from, to},
			},
			{
				label: "finance-credit-hours",
				query: `SELECT COUNT(*) rows, COALESCE(MAX(updated_at),0) max_updated,
					COALESCE(SUM(source_rows),0) metric_a, COALESCE(SUM(event_rows),0) metric_b,
					COALESCE(SUM(eligible_trial_rows),0) metric_c,
					COALESCE(SUM(ignored_rows),0) metric_d,
					COALESCE(SUM(unknown_registration_rows),0) metric_e,
					COALESCE(SUM(semantics_version),0) metric_f
					FROM finance_credit_hour_states WHERE hour_ts>=? AND hour_ts<?`,
				args: []any{from, to},
			},
			{
				label: "finance-gift-boundaries",
				query: `SELECT COUNT(*) rows, COALESCE(MAX(updated_at),0) max_updated,
					COALESCE(SUM(rows),0) metric_a, COALESCE(SUM(requests),0) metric_b,
					COALESCE(SUM(consume_quota),0) metric_c, COALESCE(SUM(refund_quota),0) metric_d,
					COALESCE(SUM(refund_records),0) metric_e,
					COALESCE(SUM(user_id),0) metric_f
					FROM finance_gift_boundary_states WHERE hour_ts>=? AND hour_ts<?`,
				args: []any{from, to},
			},
		}
		for _, aggregate := range factsAggregates {
			// Gift allocation is applied AFTER the immutable monthly component
			// is loaded. Scope-only boundary repairs must invalidate the full
			// report, not rebuild unchanged base usage/cost/day aggregates.
			if !includeCUR && aggregate.label == "finance-gift-boundaries" {
				continue
			}
			if err := writeAggregate(factsDB, aggregate.label, aggregate.query, aggregate.args...); err != nil {
				return "", err
			}
		}
		if includeCUR {
			hash.section = "gift-opening-proofs"
			// A selected month's opening gift balance depends on the entire
			// earlier ledger. Monthly base components do not contain gift
			// allocation and deliberately keep their narrower dependencies.
			seed, err := financeStartHour(m.cfg.FinanceStartDate)
			if err != nil {
				return "", err
			}
			rows, err := factsDB.WithContext(ctx).Raw(`
				SELECT 'user' kind,hour_ts,0 user_id,source_epoch,status,content_hash,semantics_version
				FROM finance_user_hour_states WHERE hour_ts>=? AND hour_ts<?
				UNION ALL SELECT 'credit',hour_ts,0,source_epoch,status,content_hash,semantics_version
				FROM finance_credit_hour_states WHERE hour_ts>=? AND hour_ts<?
				UNION ALL SELECT 'boundary',hour_ts,user_id,source_epoch,status,content_hash,0
				FROM finance_gift_boundary_states WHERE hour_ts>=? AND hour_ts<?
				ORDER BY kind,hour_ts,user_id,source_epoch`,
				min(seed, from), to, min(seed, from), to, min(seed, from), to).Rows()
			if err != nil {
				return "", fmt.Errorf("读取赠送期初依据版本: %w", err)
			}
			for rows.Next() {
				var kind, epoch, status, content string
				var hour, user, version int64
				if err := rows.Scan(&kind, &hour, &user, &epoch, &status, &content, &version); err != nil {
					_ = rows.Close()
					return "", err
				}
				_, _ = fmt.Fprintf(hash, "gift-proof|%q|%d|%d|%q|%q|%q|%d\n", kind, hour, user, epoch, status, content, version)
			}
			err = rows.Err()
			_ = rows.Close()
			if err != nil {
				return "", err
			}
		}
	}

	hash.section = "cur-artifact"
	if includeCUR && m.cfg.FinanceCURArtifactEnabled {
		path := strings.TrimSpace(m.cfg.FinanceCURArtifactPath)
		version, err := financeCURArtifactSourceVersion(ctx, path)
		if err != nil {
			return "", fmt.Errorf("读取 AWS CUR 成本产物版本: %w", err)
		}
		_, _ = fmt.Fprintf(hash, "cur-artifact|%q|%s\n", path, version)
	} else if includeCUR {
		_, _ = hash.Write([]byte("cur-artifact|disabled\n"))
	}

	return hex.EncodeToString(hash.Sum(nil)), nil
}

type financeReportSourceAggregate struct {
	Rows       int64 `gorm:"column:rows"`
	MaxUpdated int64 `gorm:"column:max_updated"`
	MetricA    int64 `gorm:"column:metric_a"`
	MetricB    int64 `gorm:"column:metric_b"`
	MetricC    int64 `gorm:"column:metric_c"`
	MetricD    int64 `gorm:"column:metric_d"`
	MetricE    int64 `gorm:"column:metric_e"`
	MetricF    int64 `gorm:"column:metric_f"`
}
