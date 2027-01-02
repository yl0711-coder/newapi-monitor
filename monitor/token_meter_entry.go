package monitor

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"gorm.io/gorm"
)

// The entry projection is safe to freeze after the edge evidence expires.
// All correlation uses the keyed request identity. Time and size are never
// used to select one of several different entries for the same identity.
type tokenMeterEntry struct {
	unresolved    bool
	journal       bool
	Status        string   `json:"status"`
	Mode          string   `json:"mode"`
	Refs          []string `json:"refs,omitempty"`
	ReadTruncated bool     `json:"read_truncated,omitempty"`
	Route         string   `json:"route,omitempty"`
	HTTP          *int     `json:"http_status,omitempty"`
	Bytes         *int64   `json:"request_length,omitempty"`
	LengthState   string   `json:"length_state,omitempty"`
	Declared      *int64   `json:"content_length,omitempty"`
	DeclaredState string   `json:"declared_state,omitempty"`
	Encoding      string   `json:"content_encoding,omitempty"`
	At            *int64   `json:"event_ms,omitempty"`
}

func (e tokenMeterEntry) needsEntryRetry(o TokenMeterObservation, readFailed bool) bool {
	return readFailed || e.unresolved || e.Status == "truncated" && o.WakeReasons&tokenWakeEntry != 0
}

const tokenEntryLifetime int64 = 24 * 60 * 60

type tokenMeterKey struct{ id, digest string }

func (m *Monitor) tokenMeterEntrySourceReason(mode string) string {
	switch {
	case mode == "off":
		return "source_off"
	case m.nginxEvidenceDB == nil:
		return "entry_store_unavailable"
	default:
		return ""
	}
}

func (o TokenMeterObservation) retainedTokenMeterEntry(status, mode string) (tokenMeterEntry, error) {
	entry := tokenMeterEntry{Status: status, Mode: mode}
	switch o.LinkStatus {
	case "linked", "pilot", "conflict", "truncated":
		if o.EdgeJSON != "" {
			if err := json.Unmarshal([]byte(o.EdgeJSON), &entry); err != nil {
				return entry, err
			}
		}
		if o.LinkStatus == "truncated" {
			// Legacy truncation could be batch-wide. Keep its unresolved
			// identity until two actual witnesses establish a conflict.
			entry.Status = "truncated"
			if len(entry.Refs) >= 2 {
				entry.Status = "conflict"
			}
		}
	}
	return entry, nil
}

func (m *Monitor) tokenMeterEntries(ctx context.Context, obs []TokenMeterObservation, now int64) (map[int64]tokenMeterEntry, error) {
	out := make(map[int64]tokenMeterEntry, len(obs))
	mode := nginxEvidenceMode(m.cfg.NginxEvidenceMode)
	sourceReason := m.tokenMeterEntrySourceReason(mode)
	var queries []string
	var args []any
	for _, o := range obs {
		status := "pending"
		switch {
		case sourceReason != "":
			status = sourceReason
		case o.KeyID == "" && o.PreviousKeyID == "":
			status = "identity_unavailable"
		case now-o.CreatedAt > tokenEntryLifetime:
			status = "expired"
		}
		entry, err := o.retainedTokenMeterEntry(status, mode)
		if err != nil {
			return nil, err
		}
		queued := o.WakeReasons&tokenWakeEntry != 0
		entry.unresolved = o.WakeReasons&(tokenWakeEntry|tokenWakeReadRetry) != 0 && sourceReason != ""
		out[o.LogID] = entry
		if sourceReason != "" {
			continue
		}
		var predicates []string
		requestArgs := []any{o.LogID}
		for _, k := range []tokenMeterKey{{o.KeyID, o.RequestHMAC}, {o.PreviousKeyID, o.PreviousHMAC}} {
			if k.id == "" || k.digest == "" || !m.nginxEvidenceKeyAllowed(k.id) {
				continue
			}
			predicates = append(predicates, "(hmac_key_id=? AND oneapi_id_hmac=?)")
			requestArgs = append(requestArgs, k.id, k.digest)
		}
		if len(predicates) > 0 {
			// Limit the indexed lookup before counting and sorting. A request
			// contributes at most four witnesses and cannot consume another's cap.
			const columns = "event_id,event_ms,route,status,request_length,request_length_state,content_encoding,content_length,content_length_state"
			// Receipt is authoritative even when journal consumption lags the
			// deadline. Event time and worker execution time are not receipt time.
			// Older stores can have an ordinary due timestamp instead of the bit.
			deadline := o.CreatedAt + tokenEntryLifetime
			timely := o.tokenEntryTimely()
			identityArgs := requestArgs[1:]
			requestArgs = append(requestArgs, deadline, now <= deadline || timely)
			const arrived = " AND (received_at BETWEEN 1 AND ? OR (COALESCE(received_at,0)=0 AND ?))"
			entry.unresolved = timely
			identity := " FROM nginx_request_evidences WHERE (" + strings.Join(predicates, " OR ") + ")"
			hits := "(SELECT " + columns + identity + arrived + " LIMIT 257) AS hits"
			// A legacy wake may have inherited a stale worker clock. Emit a
			// zero-count row only when the same read snapshot positively proves
			// that an identity exists, but all its dated receipts were late.
			if queued || timely || o.WakeReasons&tokenWakeReadRetry != 0 {
				hits = "(SELECT 1) LEFT JOIN " + hits + " ON TRUE WHERE hits.event_id IS NOT NULL OR EXISTS (SELECT 1" + identity + " AND received_at>?)"
				requestArgs = append(requestArgs, identityArgs...)
				requestArgs = append(requestArgs, deadline)
			}
			queries = append(queries, "SELECT * FROM (SELECT ? AS log_id, hits.*, count(hits.event_id) OVER () AS match_count FROM "+hits+" ORDER BY event_id LIMIT 4)")
			args = append(args, requestArgs...)
			entry.ReadTruncated = false // A successful empty read is complete too.
			out[o.LogID] = entry
		} else {
			entry.unresolved = queued
			if entry.Status == "pending" || entry.Status == "expired" {
				entry.Status = "identity_unavailable"
			}
			out[o.LogID] = entry
		}
	}
	if len(queries) == 0 {
		return out, nil
	}
	var rows []struct {
		NginxRequestEvidence `gorm:"embedded"`
		LogID                int64
		MatchCount           int
	}
	if err := m.nginxEvidenceDB.WithContext(ctx).Table("("+strings.Join(queries, " UNION ALL ")+") AS requests", args...).Order("log_id, event_id").Find(&rows).Error; err != nil {
		return nil, err
	}
	for _, e := range rows {
		old := out[e.LogID]
		if e.MatchCount == 0 {
			// A sentinel carries no event identity, never counts toward conflict,
			// and cannot downgrade a retained match or unresolved truncation.
			if old.Status == "pending" || old.Status == "expired" {
				old.Status = "expired"
			}
			old.unresolved = old.Status == "truncated"
			out[e.LogID] = old
			continue
		}
		if old.Status == "conflict" || e.MatchCount > 1 || (len(old.Refs) > 0 && old.Refs[0] != e.EventID) {
			if len(old.Refs) < 4 && !slices.Contains(old.Refs, e.EventID) {
				old.Refs = append(old.Refs, e.EventID)
			}
			out[e.LogID] = tokenMeterEntry{Status: "conflict", Mode: mode, Refs: old.Refs, ReadTruncated: e.MatchCount > 256}
			continue
		}
		if old.Status == "truncated" {
			old.Refs = []string{e.EventID}
			out[e.LogID] = old
			continue
		}
		link := "linked"
		if mode != "verified" {
			link = "pilot"
		}
		out[e.LogID] = tokenMeterEntry{Status: link, Mode: mode, Refs: []string{e.EventID}, Route: e.Route, HTTP: &e.Status, Bytes: e.RequestLength, LengthState: e.RequestLengthState,
			Declared: e.ContentLength, DeclaredState: e.ContentLengthState, Encoding: e.ContentEncoding, At: &e.EventMS}
	}
	for id, e := range out {
		if e.unresolved && e.Status == "expired" {
			e.Status = "source_failed"
			out[id] = e
		}
	}
	return out, nil
}

// An OR across current and previous keys can make SQLite walk the
// entire epoch under the shared write lock. Seek both identities first.
// IN deduplicates a row even when both identities match.
const tokenMeterWakeRowIDs = "rowid IN (" + tokenMeterWakeSelect + ")"
const tokenMeterWakeSelect = `
 SELECT rowid FROM token_meter_observations INDEXED BY idx_tm_obs_request
 WHERE source_epoch=? AND key_id=? AND request_hmac IN ?
 UNION ALL
 SELECT rowid FROM token_meter_observations INDEXED BY idx_tm_obs_previous
 WHERE source_epoch=? AND previous_key_id=? AND previous_hmac IN ?`

// Consume the existing event generation journal in bounded pages. Source store
// replacement gets a distinct cursor so its first generation cannot be skipped.
func (m *Monitor) wakeTokenMeterEntries(ctx context.Context, epoch string, now time.Time) error {
	if nginxEvidenceMode(m.cfg.NginxEvidenceMode) == "off" || m.nginxEvidenceDB == nil {
		return nil
	}
	var clock struct {
		SourceID   string
		Generation int64
	}
	if err := m.nginxEvidenceDB.WithContext(ctx).Raw("SELECT source_id,generation FROM nginx_evidence_change_clock_v1 WHERE id=1").Scan(&clock).Error; err != nil {
		return err
	}
	if clock.SourceID == "" {
		return errWBConflict
	}
	if clock.Generation == 0 {
		return nil
	}
	s, ok, err := m.claimTokenMeter(ctx, TokenMeterState{Task: "edge-" + clock.SourceID, SourceEpoch: epoch})
	if err != nil {
		return err
	}
	if !ok {
		return errWBConflict
	}
	defer m.releaseTokenMeter(ctx, s, "")
	var changes []struct {
		Generation   int64
		ReceivedAt   int64
		HMACKeyID    string `gorm:"column:hmac_key_id"`
		OneapiIDHMAC string `gorm:"column:oneapi_id_hmac"`
	}
	if err := m.nginxEvidenceDB.WithContext(ctx).Raw("SELECT c.generation,e.hmac_key_id,e.oneapi_id_hmac,e.received_at FROM nginx_evidence_changes_v1 c JOIN nginx_request_evidences e ON e.event_id=c.event_id WHERE c.generation>? AND c.generation<=? ORDER BY c.generation LIMIT 256", s.CursorID, clock.Generation).Scan(&changes).Error; err != nil {
		return err
	}
	if len(changes) == 0 && s.CursorID == clock.Generation {
		return nil
	}
	receipts := make([][3]any, 0, len(changes))
	for _, c := range changes {
		if c.OneapiIDHMAC == "" {
			continue
		}
		received := c.ReceivedAt
		if received == 0 {
			received = now.Unix()
		}
		receipts = append(receipts, [3]any{c.HMACKeyID, c.OneapiIDHMAC, received})
	}
	return m.tokenMeterLocalWrite(ctx, func(tx *gorm.DB) error {
		through := clock.Generation
		if len(changes) == 256 {
			through = changes[len(changes)-1].Generation
		}
		if err := tokenMeterCommit(tx, s, map[string]any{"cursor_id": through, "last_success": now.Unix()}); err != nil {
			return err
		}
		return tokenEntryWake(tx, epoch, now.Unix(), receipts)
	})
}
