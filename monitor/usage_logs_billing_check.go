package monitor

import "context"

// Rows are filtered here, not by SQL, so each statement reads fewer of them.
const usageLogsBillingCandidates = 1000

// usageLogBillingCheck tells staff why a customer sees no price formula for a
// charge. The recorded charge itself is never changed.
type usageLogBillingCheck struct {
	State   string `json:"state"` // mismatch / unsupported / incomplete
	Message string `json:"message"`
}

func checkUsageLogBilling(it usageLogItem) *usageLogBillingCheck {
	if it.Type != 2 {
		return nil
	}
	c := checkPortalBilling(LogRow{Type: 2, PromptTokens: it.PromptTokens, CompletionTokens: it.CompletionTokens,
		billingQuota: it.Quota, billingFactsValid: true}, parsePortalLogEvidence(it.Other))
	if c.State == "matched" {
		return nil
	}
	return &usageLogBillingCheck{State: c.State, Message: c.Message}
}

func (f usageLogFilter) billingScope() bool {
	return f.DiagnosticScope == "billing_mismatch" || f.DiagnosticScope == "billing_unverified"
}

// queryUsageLogsBillingBatch reads every consumption record among the
// candidates and keeps those whose check has the wanted outcome.
func queryUsageLogsBillingBatch(ctx context.Context, db usageLogsQuerier, f usageLogFilter, where *usageLogWhere, cursor *usageLogCursor, page, size, cap int, mysql bool) (usageLogsDiagnosticBatch, error) {
	cap = min(cap, usageLogsBillingCandidates)
	r, err := readUsageLogsDiagnosticBatch(ctx, db, f, where, cursor, page, cap, cap, mysql)
	if err != nil {
		return r, err
	}
	kept := []usageLogItem{}
	for i, it := range r.Items {
		if it.BillingCheck == nil || (it.BillingCheck.State == "mismatch") != (f.DiagnosticScope == "billing_mismatch") {
			continue
		}
		if len(kept) == size {
			last := kept[size-1]
			r.HasMore, r.Next, r.Scanned = true, &usageLogCursor{CreatedAt: last.CreatedAt, ID: last.ID}, int64(i)
			r.ScanPending, r.ScanCursor, r.Total, r.TotalPending = false, nil, nil, true
			break
		}
		kept = append(kept, it)
	}
	r.Items, r.PageSize = kept, size
	if !r.TotalPending {
		r.Total = len(kept)
	}
	return r, nil
}
