package recon

import (
	"bytes"
	"encoding/json"
	"slices"
)

// Coverage is observed source coverage, NOT a watermark inferred from month To.
type Coverage struct {
	Expected, Synced, Final, Failed, Stale, Unfinal, UnfinalFirst, Since, Revisions int64
	Missing                                                                         []int64
}
type UserGap struct {
	Domain   string   `json:"domain"`
	Problems []string `json:"problems"`
}
type EvidenceGap struct {
	Reason         string `json:"reason"`
	Domain         string `json:"domain"`
	RelatedDomain  string `json:"related_domain,omitempty"`
	From           int64  `json:"from"`
	To             int64  `json:"to"`
	UserID         int64  `json:"user_id"`
	CustomerID     string `json:"customer_id,omitempty"`
	ChannelID      int64  `json:"channel_id"`
	ConsumeLogRows int64  `json:"consume_log_rows"`
	Internal       bool   `json:"internal"`
}
type BillProgress struct {
	Domain                string `json:"domain"`
	Provider              string `json:"provider"`
	ExpectedThrough       int64  `json:"expected_publish_through"`
	DataUntil             int64  `json:"data_until"`
	FinalityThrough       int64  `json:"finality_through"`
	RefreshGraceSeconds   int64  `json:"refresh_grace_seconds"`
	WatermarkLagSeconds   int64  `json:"watermark_lag_seconds"`
	WatermarkStatus       string `json:"watermark_status"`
	PendingUsageHours     int64  `json:"normal_pending_usage_hours"`
	ProvisionalUsageHours int64  `json:"normal_provisional_usage_hours"`
	OverdueUsageHours     int64  `json:"overdue_usage_hours"`
}
type Supplier struct {
	Domain            string          `json:"domain"`
	HasFacts          bool            `json:"has_facts"`
	BillCapable       bool            `json:"bill_capable"`
	BillComplete      bool            `json:"bill_complete"`
	Integrity         string          `json:"integrity"`
	UnresolvedBuckets int64           `json:"unresolved_buckets"`
	DroppedFaceUnits  int64           `json:"dropped_face_units"`
	Control           json.RawMessage `json:"control"`
	UnknownRevenue    int64           `json:"unknown_cost_revenue"`
	UnknownRows       int64           `json:"unknown_cost_rows"`
	UnmatchedCost     int64           `json:"unmatched_cost"`
	Problems          []string        `json:"problems"`
}
type Check struct{ ID, Name, Level, Detail string }
type Quality struct {
	Coverage                         Coverage
	EvidenceGaps                     []EvidenceGap
	BillProgress                     []BillProgress
	Suppliers                        []Supplier
	Checks                           []Check
	SourceLimitations, StrictReasons []string
	CloseReference                   *CloseReference
	PossibleShared, ConfirmedShared  []json.RawMessage
}

type CloseReference struct {
	Sequence     int64  `json:"seq"`
	Facts        string `json:"facts_sha256"`
	AmountsMatch bool   `json:"amounts_match"`
	FactsMatch   bool   `json:"facts_match"`
}

func structured[T any](b []byte, required, optional, nullable []string) (T, error) {
	var out T
	var m map[string]json.RawMessage
	if json.Unmarshal(b, &m) != nil || m == nil {
		return out, ErrInvalid
	}
	for key, value := range m {
		if !slices.Contains(required, key) && !slices.Contains(optional, key) {
			return out, ErrInvalid
		}
		if bytes.Equal(value, []byte("null")) && !slices.Contains(nullable, key) {
			return out, ErrInvalid
		}
	}
	for _, key := range required {
		if _, ok := m[key]; !ok {
			return out, ErrInvalid
		}
	}
	if json.Unmarshal(b, &out) != nil {
		return out, ErrInvalid
	}
	return out, nil
}
func records[T any](b []byte, required, optional, nullable []string) ([]T, error) {
	// Older serializers use null for empty slices. It is not a completeness proof.
	if bytes.Equal(b, []byte("null")) {
		return nil, nil
	}
	var raw []json.RawMessage
	if json.Unmarshal(b, &raw) != nil {
		return nil, ErrInvalid
	}
	out := make([]T, 0, len(raw))
	for _, row := range raw {
		v, e := structured[T](row, required, optional, nullable)
		if e != nil {
			return nil, e
		}
		out = append(out, v)
	}
	return out, nil
}
func parseQuality(m map[string]json.RawMessage) (Quality, error) {
	var q Quality
	var e error
	if !bytes.Equal(m["closed"], []byte("null")) {
		c, e := structured[CloseReference](m["closed"], []string{"seq", "facts_sha256", "amounts_match", "facts_match"}, nil, nil)
		if e != nil || c.Sequence < 1 || !validDigest(c.Facts) {
			return q, ErrInvalid
		}
		q.CloseReference = &c
	}
	for _, p := range []struct {
		k string
		v *[]json.RawMessage
	}{{"possible_shared_bill_sources", &q.PossibleShared}, {"confirmed_shared_bill_sources", &q.ConfirmedShared}} {
		if bytes.Equal(m[p.k], []byte("null")) {
			continue
		}
		if json.Unmarshal(m[p.k], p.v) != nil {
			return q, ErrInvalid
		}
		for _, raw := range *p.v {
			var row map[string]json.RawMessage
			if json.Unmarshal(raw, &row) != nil || row == nil {
				return q, ErrInvalid
			}
		}
	}
	q.Coverage, e = structured[Coverage](m["usage"], []string{"Expected", "Synced", "Final", "Failed", "Stale", "Unfinal", "UnfinalFirst", "Missing", "Since", "Revisions"}, nil, []string{"Missing"})
	if e != nil {
		return q, e
	}
	c := q.Coverage
	if c.Expected < 0 || c.Synced < 0 || c.Final < 0 || c.Failed < 0 || c.Stale < 0 || c.Unfinal < 0 || c.Since < 0 || c.UnfinalFirst < 0 || c.Revisions < 0 || c.Synced > c.Expected || c.Final > c.Synced {
		return q, ErrInvalid
	}
	for _, hour := range c.Missing {
		if hour <= 0 {
			return q, ErrInvalid
		}
	}
	q.EvidenceGaps, e = records[EvidenceGap](m["evidence_gaps"], []string{"reason", "domain", "from", "to", "user_id", "channel_id", "consume_log_rows", "internal"}, []string{"related_domain", "customer_id"}, nil)
	if e != nil {
		return q, e
	}
	for _, g := range q.EvidenceGaps {
		if g.Reason == "" || g.From < 0 || g.To < 0 || g.UserID < 0 || g.ChannelID < 0 || g.ConsumeLogRows < 0 || g.From > g.To {
			return q, ErrInvalid
		}
	}
	q.BillProgress, e = records[BillProgress](m["bill_progress"], []string{"domain", "provider", "expected_publish_through", "data_until", "finality_through", "refresh_grace_seconds", "watermark_lag_seconds", "watermark_status", "normal_pending_usage_hours", "normal_provisional_usage_hours", "overdue_usage_hours"}, nil, nil)
	if e != nil {
		return q, e
	}
	for _, v := range q.BillProgress {
		if v.Domain == "" || v.ExpectedThrough < 0 || v.DataUntil < 0 || v.FinalityThrough < 0 || v.RefreshGraceSeconds < 0 || v.WatermarkLagSeconds < 0 || v.PendingUsageHours < 0 || v.ProvisionalUsageHours < 0 || v.OverdueUsageHours < 0 {
			return q, ErrInvalid
		}
	}
	q.Suppliers, e = records[Supplier](m["suppliers"], []string{"domain", "has_facts", "bill_capable", "bill_complete", "integrity", "unresolved_buckets", "dropped_face_units", "control", "unknown_cost_revenue", "unknown_cost_rows", "unmatched_cost", "problems"}, nil, []string{"problems"})
	if e != nil {
		return q, e
	}
	for _, s := range q.Suppliers {
		var control map[string]json.RawMessage
		if s.UnresolvedBuckets < 0 || s.DroppedFaceUnits < 0 || s.UnknownRows < 0 || json.Unmarshal(s.Control, &control) != nil || control == nil {
			return q, ErrInvalid
		}
	}
	q.Checks, e = records[Check](m["checks"], []string{"ID", "Name", "Level", "Detail"}, nil, nil)
	if e != nil {
		return q, e
	}
	q.SourceLimitations, e = field[[]string](m, "limitations")
	return q, e
}
