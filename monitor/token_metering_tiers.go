package monitor

import (
	"encoding/json"

	"github.com/yl0711-coder/newapi-monitor/internal/metering"
)

// Reuse the portal's complete, bounded tier parser. Persist only the numeric
// operands for supported text terms, never expr_b64 or raw source expressions.
func normalizeTokenMeterSnapshot(prompt, completion, other json.RawMessage) metering.Snapshot {
	s := metering.Normalize(prompt, completion, other)
	if s.Mode != "tiered_expr" || s.PriceBlock != "" || len(s.FormatErrors) > 0 {
		return s
	}
	p, ok := portalRecordedTierPrices(parsePortalLogEvidence(string(other)))
	if !ok {
		return s
	}
	for k := range p.Used {
		switch k {
		case "p", "c", "cc", "cr", "cc1h":
		default:
			s.PriceBlock = "tier_nontext_terms"
			return s
		}
	}
	for _, b := range p.Branches {
		tier := metering.Tier{Op: b.Op, Threshold: b.Threshold.Text, Rates: make(map[string]string, len(b.Prices))}
		for k, v := range b.Prices {
			tier.Rates[k] = v.Text
		}
		s.Tiers = append(s.Tiers, tier)
	}
	s.MatchedTier = p.Index
	return s
}
