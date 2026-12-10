package monitor

import (
	"context"
	"fmt"
	"time"
)

// One synchronous request may read several date slices. Accumulate durations
// across those reads without emitting source identifiers or an extra query.
type logChainListTiming struct {
	gate, connection, execute, receive, decode               time.Duration
	rowAttribution, enrichment, faultRefresh, savedDiagnosis time.Duration
	attributedRows, refreshedRows                            int
}

type logChainListTimingKey struct{}

func logChainTimings(ctx context.Context) *logChainListTiming {
	t, _ := ctx.Value(logChainListTimingKey{}).(*logChainListTiming)
	return t
}

func (t *logChainListTiming) header() string {
	ms := func(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
	total := t.rowAttribution + t.enrichment + t.faultRefresh + t.savedDiagnosis
	return fmt.Sprintf("gate;dur=%.3f, connection;dur=%.3f, execute;dur=%.3f, receive;dur=%.3f, decode;dur=%.3f, attribution;dur=%.3f, row_attribution;dur=%.3f;desc=\"%d rows\", enrichment;dur=%.3f, fault_refresh;dur=%.3f;desc=\"%d rows\", saved_diagnosis;dur=%.3f",
		ms(t.gate), ms(t.connection), ms(t.execute), ms(t.receive), ms(t.decode), ms(total),
		ms(t.rowAttribution), t.attributedRows, ms(t.enrichment), ms(t.faultRefresh), t.refreshedRows, ms(t.savedDiagnosis))
}
