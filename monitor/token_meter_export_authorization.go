package monitor

import (
	"archive/zip"
	"bytes"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"

	"gorm.io/gorm"
)

// The private receipt points to existing local consumption keys, independently
// of the immutable exported revision. It never contains source request IDs or
// changes the contents of the ZIP delivered to the supplier.
type tokenMeterPackageScope struct {
	Grant   json.RawMessage           `json:"grant"`
	From    int64                     `json:"from"`
	To      int64                     `json:"to"`
	Members []tokenMeterPackageMember `json:"members"`
}

type tokenMeterPackageMember struct {
	Key      int64 `json:"local_log_key"`
	Revision int64 `json:"revision"`
}

func (q tokenMeterExportRequest) packageScope(grant json.RawMessage) (tokenMeterPackageScope, bool) {
	s := tokenMeterPackageScope{Grant: grant, From: q.From, To: q.To}
	seen := map[int64]bool{}
	for _, selected := range q.Selection {
		id, ok := tokenMeterPositiveID(selected.LogID)
		if !ok || seen[id] || selected.Revision < 1 || len(selected.DecisionHash) != 64 {
			return s, false
		}
		seen[id] = true
		s.Members = append(s.Members, tokenMeterPackageMember{id, selected.Revision})
	}
	return s, true
}

// authorize checks the selection in tx. Channel ownership periods live in
// the main store and are read through main.
func (s tokenMeterPackageScope) authorize(tx, main *gorm.DB, g tokenMeterGrant) error {
	if len(s.Members) == 0 || len(s.Members) > 100 || s.From < g.From || s.To > g.To || s.From >= s.To {
		return errTokenGrant
	}
	args := make([]any, 0, len(s.Members)*2+2)
	seen := map[int64]bool{}
	for _, member := range s.Members {
		if member.Key <= 0 || member.Revision <= 0 || seen[member.Key] {
			return errTokenGrant
		}
		seen[member.Key] = true
		args = append(args, member.Key, member.Revision)
	}
	args = append(args, g.SourceEpoch, g.SourceEpoch)
	values := strings.TrimSuffix(strings.Repeat("(?,?),", len(s.Members)), ",")
	// Both the selected revision and its current successor must independently
	// belong to this supplier at their respective occurrence times. The
	// hourly ownership history is authoritative even before reassessment.
	// The zero-hour baseline and any recorded unknown interval cannot certify
	// ownership. At most 200 primary-key results perform indexed as-of reads.
	const projection = `SELECT f.source_epoch,f.log_id,f.supplier,f.channel_id,f.occurred_at,f.current,
		f.revision=m.revision AS selected,
		CASE WHEN json_valid(f.evidence_json) THEN json_extract(f.evidence_json,'$.vendor') END AS vendor
		FROM members m JOIN token_meter_findings f ON f.source_epoch=? AND f.log_id=m.log_id AND `
	var current []struct {
		TokenMeterFinding
		Selected bool
		Vendor   string
	}
	err := tx.Raw("WITH members(log_id,revision) AS (VALUES "+values+") "+projection+"f.revision=m.revision UNION ALL "+projection+"f.current=1", args...).Scan(&current).Error
	if err != nil {
		return err
	}
	if len(current) != 2*len(s.Members) {
		return errTokenGrant
	}
	owners := make([][2]int64, len(current))
	for i, f := range current {
		owners[i] = [2]int64{f.ChannelID, f.OccurredAt}
	}
	recorded, err := tokenMeterRecordedDomains(main, owners)
	if err != nil {
		return err
	}
	selectedVendor := map[int64]tokenMeterVendorEvidence{}
	currentVendor := map[int64]tokenMeterVendorEvidence{}
	for i, f := range current {
		if !g.allows(f.TokenMeterFinding) || f.OccurredAt < s.From || f.OccurredAt >= s.To || recorded[i] == nil || *recorded[i] != g.ID {
			return errTokenGrant
		}
		if f.Vendor != "" {
			var proof tokenMeterVendorEvidence
			if json.Unmarshal([]byte(f.Vendor), &proof) != nil {
				return errTokenStale
			}
			if f.Selected {
				selectedVendor[f.LogID] = proof
			}
			if f.Current {
				currentVendor[f.LogID] = proof
			}
		}
	}
	for id, selected := range selectedVendor {
		if !tokenMeterVerifiedReceiptsStillMatch(selected, currentVendor[id]) {
			return errTokenStale
		}
	}
	return nil
}

// A frozen historical decision remains readable internally. A supplier must
// not download a positive receipt after its request binding was withdrawn.
func tokenMeterVerifiedReceiptsStillMatch(selected, current tokenMeterVendorEvidence) bool {
	oldDebit, debit := selected.SupplierDebit, current.SupplierDebit
	if oldDebit.State == "verified" && (debit.State != "verified" || oldDebit.Amount == nil || debit.Amount == nil ||
		*oldDebit.Amount != *debit.Amount || oldDebit.Unit != debit.Unit ||
		!tokenMeterSameReceiptReferences(oldDebit.References, oldDebit.Bindings, debit.References, debit.Bindings)) {
		return false
	}
	oldCount, count := selected.OfficialCount, current.OfficialCount
	return oldCount.State != "verified" || (count.State == "verified" && oldCount.InputTokens != nil && count.InputTokens != nil &&
		*oldCount.InputTokens == *count.InputTokens && (oldCount.FixedInputSHA == "" || oldCount.FixedInputSHA == count.FixedInputSHA) &&
		tokenMeterSameReceiptReferences(oldCount.References, oldCount.Bindings, count.References, count.Bindings))
}

func tokenMeterSameReceiptReferences(oldRefs, oldBindings, refs, bindings []string) bool {
	return len(oldRefs) > 0 && len(oldRefs) == len(oldBindings) && slices.Equal(oldRefs, refs) && slices.Equal(oldBindings, bindings)
}

func tokenMeterStoredExportScopeMatches(raw string, grant json.RawMessage) bool {
	if raw == string(grant) {
		return true
	}
	var scope tokenMeterPackageScope
	return json.Unmarshal([]byte(raw), &scope) == nil && bytes.Equal(scope.Grant, grant)
}

func (m *Monitor) authorizeTokenMeterDownload(tx *gorm.DB, e TokenMeterExport, g tokenMeterGrant, grant json.RawMessage) error {
	var scope tokenMeterPackageScope
	if e.ScopeJSON == string(grant) {
		legacy, err := m.legacyTokenMeterPackageScope(tx, e, g)
		if err != nil {
			return err
		}
		scope = legacy
	} else if json.Unmarshal([]byte(e.ScopeJSON), &scope) != nil || !bytes.Equal(scope.Grant, grant) {
		return errTokenGrant
	}
	return scope.authorize(tx, m.tokenMeterMainTx(tx), g)
}

func tokenMeterArchiveMember(z *zip.Reader, name string, limit int64) ([]byte, error) {
	for _, f := range z.File {
		if f.Name != name {
			continue
		}
		if f.UncompressedSize64 > uint64(limit) {
			return nil, errTokenStale
		}
		r, err := f.Open()
		if err != nil {
			return nil, errTokenStale
		}
		data, err := io.ReadAll(io.LimitReader(r, limit+1))
		closeErr := r.Close()
		if err != nil || closeErr != nil || int64(len(data)) > limit {
			return nil, errTokenStale
		}
		return data, nil
	}
	return nil, errTokenStale
}

type tokenMeterLegacySelection struct{ at, channel, revision int64 }

func (m *Monitor) legacyTokenMeterPackageScope(tx *gorm.DB, e TokenMeterExport, g tokenMeterGrant) (tokenMeterPackageScope, error) {
	var scope tokenMeterPackageScope
	z, err := zip.NewReader(bytes.NewReader(e.Archive), int64(len(e.Archive)))
	if err != nil || len(z.File) != 5 {
		return scope, errTokenStale
	}
	meta, err := tokenMeterArchiveMember(z, "manifest.json", 64<<10)
	if err != nil {
		return scope, err
	}
	var manifest struct {
		From, To int64
		Supplier string
		Count    int `json:"unique_requests"`
	}
	if json.Unmarshal(meta, &manifest) != nil || manifest.Supplier != g.ID || manifest.Count < 1 || manifest.Count > 100 {
		return scope, errTokenStale
	}
	scope.From, scope.To = manifest.From, manifest.To
	data, err := tokenMeterArchiveMember(z, "requests.csv", 256<<10)
	if err != nil {
		return scope, err
	}
	csvRows, err := csv.NewReader(bytes.NewReader(data)).ReadAll()
	if err != nil || len(csvRows) != 1+manifest.Count {
		return scope, errTokenStale
	}
	header := csvRows[0]
	if len(header) < 7 || header[0] != "event_ref" || header[1] != "utc" || header[4] != "channel_id" || header[6] != "revision" {
		return scope, errTokenStale
	}
	selected := make(map[string]tokenMeterLegacySelection, len(csvRows)-1)
	seconds := make([]int64, 0, len(csvRows)-1)
	for _, line := range csvRows[1:] {
		at, tErr := time.Parse(time.RFC3339, line[1])
		ch, cErr := strconv.ParseInt(line[4], 10, 64)
		rev, rErr := strconv.ParseInt(line[6], 10, 64)
		_, dup := selected[line[0]]
		if tErr != nil || cErr != nil || rErr != nil || ch <= 0 || rev <= 0 || dup || at.Unix() < scope.From || at.Unix() >= scope.To {
			return scope, errTokenStale
		}
		selected[line[0]] = tokenMeterLegacySelection{at.Unix(), ch, rev}
		seconds = append(seconds, at.Unix())
	}
	// Old receipts contain only package-scoped aliases. Probe at most 2,049
	// indexed frozen revisions for the original supplier and exact seconds.
	// Fail closed on overflow, missing identities, or ambiguous references.
	const limit = 2048
	var candidates []TokenMeterFinding
	err = tx.Select("source_epoch,log_id,occurred_at,channel_id,revision").Where("supplier=? AND occurred_at IN ?", g.ID, seconds).Limit(limit + 1).Find(&candidates).Error
	if err != nil {
		return scope, err
	}
	if len(candidates) > limit {
		return scope, errTokenGrant
	}
	matched := map[string]bool{}
	for _, f := range candidates {
		if f.SourceEpoch != g.SourceEpoch {
			continue
		}
		event := "E-" + tokenMeterDigest(m.cfg.SessionSecret, "token-package-"+e.ID+"-event", fmt.Sprint(f.SourceEpoch, ":", f.LogID))[:20]
		row, ok := selected[event]
		if ok && row == (tokenMeterLegacySelection{f.OccurredAt, f.ChannelID, f.Revision}) {
			if matched[event] {
				return scope, errTokenGrant
			}
			matched[event] = true
			scope.Members = append(scope.Members, tokenMeterPackageMember{f.LogID, f.Revision})
		}
	}
	if len(scope.Members) != manifest.Count {
		return scope, errTokenGrant
	}
	return scope, nil
}

// tokenMeterRecordedDomains returns the hourly ownership record in force at
// each (channel, time) pair, or nil when none exists. The zero-hour baseline
// cannot certify ownership. Callers pass at most 200 pairs.
func tokenMeterRecordedDomains(main *gorm.DB, at [][2]int64) ([]*string, error) {
	out := make([]*string, len(at))
	for i, p := range at {
		var rows []struct{ Domain *string }
		err := main.Raw("SELECT domain FROM finance_channel_domain_periods WHERE channel_id=? AND from_hour_ts>0 AND from_hour_ts<=? ORDER BY from_hour_ts DESC LIMIT 1", p[0], p[1]).Scan(&rows).Error
		if err != nil {
			return nil, err
		}
		if len(rows) > 0 {
			out[i] = rows[0].Domain
		}
	}
	return out, nil
}
