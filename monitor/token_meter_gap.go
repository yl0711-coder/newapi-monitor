package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"strconv"
	"strings"
	"time"

	"gorm.io/gorm"
)

// The tail may borrow slots three and four. Share one of the four
// guaranteed ordinary repair turns per twelve rounds, after the tail's
// first page. A skipped or closed selector gives its turn straight back.
func (m *Monitor) tokenGapTurn(lanes int, round uint64, slot int, task string) bool {
	if m.cfg.TokenMeterRepairGap == "" || m.tokenMeterLifecycle.backupPhase.Load() != 0 {
		return false
	}
	if lanes == 4 {
		// Keep this round odd: if the tail completes on this turn the
		// three-lane scheduler must still offer its spare read.
		return slot == 1 && task == "repair" && round%12 == 11
	}
	return lanes == 3 && slot == 3 && (task == "" || round%2 == 1)
}

// The selector is an exact existing epoch:from:to marker, not arbitrary SQL
// bounds. A reconciliation consumes one ordinary low-priority read.
func (m *Monitor) tokenGapTarget(now time.Time) (TokenMeterState, bool) {
	epoch := strings.TrimSpace(m.cfg.UsageFactsHistorySourceEpoch)
	rest, ok := strings.CutPrefix(m.cfg.TokenMeterRepairGap, epoch+":")
	if !ok || epoch == "" || len(epoch) > 96 || m.prodDB == nil || !m.cfg.TokenMeterEnabled || m.cfg.LocalSnapshotOnly || m.cfg.LogChainOnDemandOnly {
		return TokenMeterState{}, false
	}
	a, b, _ := strings.Cut(rest, ":")
	from, e1 := strconv.ParseInt(a, 10, 64)
	to, e2 := strconv.ParseInt(b, 10, 64)
	if e1 != nil || e2 != nil || from <= 0 || from >= to || to > now.Unix()/60*60-tokenMeterSealDelay {
		return TokenMeterState{}, false
	}
	return TokenMeterState{SourceEpoch: epoch, Task: tokenMeterRepairGapKey(from), WindowFrom: from, WindowTo: to}, true
}

// Like peer tasks, the auxiliary key contains only bounded, non-sensitive
// metadata. Replacing this one record, advancing the page key and writing
// facts share a single fenced commit. The original gap is never removed.
type tokenGapTotals struct {
	Rows         int64
	Quota        string
	MissingQuota int64
	Digest       string
}

type tokenGapProof struct {
	Verify, Final               bool
	Scan, Check, Verified, Seal tokenGapTotals
	Added, Corrected            int64
	Restarts                    int64
	// VerifiedID completes the exclusive lower key at CoverageFrom.
	// CutAt/CutID pin the inclusive upper key of a capacity-limited block.
	VerifiedID, CutAt, CutID int64
	FailedMissing            int64
	WaitID                   int64 `json:",omitempty"`
	WaitAfter                int64 `json:",omitempty"`
	Paged, Manifest          bool
	Wire                     tokenGapWire
}

func (sum *tokenGapTotals) include(rows []TokenMeterObservation) error {
	var amount big.Int
	if sum.Quota != "" {
		if _, ok := amount.SetString(sum.Quota, 10); !ok {
			return errors.New("invalid gap quota")
		}
	}
	for _, o := range rows {
		if o.Quota == nil {
			sum.MissingQuota++
		} else {
			amount.Add(&amount, big.NewInt(*o.Quota))
		}
		sum.Digest = tokenMeterProjectionHash([]any{sum.Digest, o.SourceEpoch, o.CreatedAt, o.LogID, o.Quota, o.InputHash})
		sum.Rows++
	}
	sum.Quota = amount.String()
	return nil
}

func tokenGapProofPrefix(s TokenMeterState) string {
	return fmt.Sprintf("repair-proof/%020d/", s.WindowFrom)
}

func loadTokenGapProof(tx *gorm.DB, s TokenMeterState) (tokenGapProof, string, error) {
	prefix := tokenGapProofPrefix(s)
	var old []TokenMeterState
	err := tx.Where("source_epoch=? AND task>=? AND task<?", s.SourceEpoch, prefix, prefix+"~").Limit(2).Find(&old).Error
	var p tokenGapProof
	if err != nil {
		return p, "", err
	}
	if len(old) == 0 && s.CursorAt == 0 && s.CursorID == 0 {
		return p, "", nil
	}
	if len(old) != 1 || old[0].WindowTo != s.WindowTo || old[0].CursorAt != s.CursorAt || old[0].CursorID != s.CursorID || old[0].CoverageFrom != s.CoverageFrom ||
		json.Unmarshal([]byte(strings.TrimPrefix(old[0].Task, prefix)), &p) != nil || old[0].RepairSweepTo != p.VerifiedID || p.VerifiedID < 0 {
		return p, "", errors.New("invalid repair checkpoint")
	}
	return p, old[0].Task, nil
}

// Compare the exact ordered prefix, including local-only rows, NULL quotas,
// equal-total substitutions and same-second IDs. The extra row is a guard
// against an unbounded local range when the source is empty or truncated.
func tokenGapCompare(tx *gorm.DB, w TokenMeterState, rows []TokenMeterObservation, more bool, p tokenGapProof) (bool, error) {
	q := tx.Table("token_meter_observations INDEXED BY idx_tm_report_obs").
		Select("source_epoch,created_at,log_id,quota,input_hash").
		Where("source_epoch=? AND created_at>=? AND created_at<? AND (created_at,log_id)>(?,?)", w.SourceEpoch, w.WindowFrom, w.WindowTo, w.CursorAt, w.CursorID)
	if more {
		tail := rows[len(rows)-1]
		q = q.Where("(created_at,log_id)<=(?,?)", tail.CreatedAt, tail.LogID)
	}
	if p.CutID > 0 {
		q = q.Where("(created_at,log_id)<=(?,?)", p.CutAt, p.CutID)
	}
	var local []TokenMeterObservation
	if err := q.Order("created_at,log_id").Limit(len(rows) + 1).Find(&local).Error; err != nil {
		return false, err
	}
	if len(local) != len(rows) {
		return false, nil
	}
	for i, o := range local {
		other := rows[i]
		if o.LogID != other.LogID || o.CreatedAt != other.CreatedAt || o.InputHash != other.InputHash ||
			(o.Quota == nil) != (other.Quota == nil) || o.Quota != nil && *o.Quota != *other.Quota {
			return false, nil
		}
	}
	return true, nil
}

// A source replay can correct an already compared identity while the
// verifier is reading a later page. Invalidate the compared prefix in
// that same writer transaction, even if the verifier has been stopped.
// No equality of aggregate amounts can stand in for that comparison.
// The proof key shares the zero-padded start with the gap marker. Read
// only its indexed key range. The auxiliary row carries the verified ID,
// so old checkpoints without a sub-second cut keep their original meaning.
const tokenGapVerifiedIDSQL = `COALESCE((SELECT v.repair_sweep_to FROM token_meter_states v
 WHERE v.source_epoch=token_meter_states.source_epoch
 AND v.task >= 'repair-proof/' || printf('%020d',token_meter_states.window_from) || '/'
 AND v.task < 'repair-proof/' || printf('%020d',token_meter_states.window_from) || '/~' LIMIT 1),0)`

func invalidateTokenGapPrefix(tx *gorm.DB, epoch string, from, firstID, to, lastID int64, expired bool) error {
	if epoch == "" || from > to {
		return nil
	}
	q := tx.Model(&TokenMeterState{}).Where("source_epoch=? AND task>=? AND task<=? AND window_to>? AND COALESCE(through,0)<window_to",
		epoch, tokenMeterRepairGapKey(0), tokenMeterRepairGapKey(to), from)
	if expired {
		// Expiring a verified prefix must not invalidate the next slice
		// at the same second. A deletion in a compared prefix still must.
		return q.Where(`repair_sweep_to>0 AND (cursor_at,cursor_id)>=(?,?)
 AND (COALESCE(NULLIF(coverage_from,0),window_from),`+tokenGapVerifiedIDSQL+`)<(?,?)`, from, firstID, to, lastID).
			Update("repair_sweep_to", 0).Error
	}
	before := "(coverage_from," + tokenGapVerifiedIDSQL + ")>=(?,?)"
	// A different lane can fill the current gap without ever adding its
	// obsolete blocked ID. Coalesce overlapping writes until the next
	// admitted probe. An invalidated prefix always takes precedence.
	return q.Where("repair_sweep_to>=0 AND (error='capacity' OR "+before+" OR (repair_sweep_to>0 AND (cursor_at,cursor_id)>=(?,?)))", from, firstID, from, firstID).
		Updates(map[string]any{
			"repair_sweep_to": gorm.Expr("CASE WHEN "+before+" THEN -1 ELSE 0 END", from, firstID),
			"error":           gorm.Expr("CASE WHEN error='capacity' THEN 'capacity_recheck' ELSE error END"),
		}).Error
}

const tokenGapBlockSeconds = 300
const tokenGapProbeInterval = int64(3 * time.Hour / time.Second)

func tokenGapSave(tx *gorm.DB, s TokenMeterState, key string, p tokenGapProof, now int64, reason string) error {
	if key != "" {
		q := tx.Where("source_epoch=? AND task=?", s.SourceEpoch, key).Delete(&TokenMeterState{})
		if q.Error != nil {
			return q.Error
		}
		if q.RowsAffected != 1 {
			return errTokenMeterLease
		}
	}
	check := TokenMeterState{SourceEpoch: s.SourceEpoch, Task: tokenGapProofPrefix(s) + tokenMeterProjectionJSON(p),
		WindowFrom: s.WindowFrom, WindowTo: s.WindowTo, CursorAt: s.CursorAt, CursorID: s.CursorID, Through: s.Through, CoverageFrom: s.CoverageFrom, RepairSweepTo: p.VerifiedID}
	if err := tx.Create(&check).Error; err != nil {
		return err
	}
	fields := map[string]any{"cursor_at": s.CursorAt, "cursor_id": s.CursorID, "coverage_from": s.CoverageFrom, "through": s.Through, "error": reason}
	fields["repair_sweep_to"] = int64(0)
	if p.Verify && s.Through != s.WindowTo {
		fields["repair_sweep_to"] = s.WindowTo
	}
	if reason == "capacity_wait" {
		// A scheduled read confirmed the wait. Preserve the original
		// rejection and its audit instead of recording a new one.
		fields["error"] = "capacity"
		return tokenMeterCommit(tx, s, fields)
	}
	if reason != "" {
		fields["last_failure"], fields["last_failure_reason"] = now, reason
	} else {
		fields["last_success"] = now
	}
	if s.Through == s.WindowTo || reason != "" {
		evidence := tokenMeterProjectionJSON(map[string]any{"from": s.WindowFrom, "to": s.WindowTo, "proof": p, "reason": reason})
		if err := tokenMeterAudit(tx, "repair_reconcile", tokenMeterProjectionHash(s.SourceEpoch), "", s.Task, evidence); err != nil {
			return err
		}
	}
	return tokenMeterCommit(tx, s, fields)
}

// A chain from different SELECTs is not a snapshot. For small ranges
// rebase the last page and compare the complete projection, including
// retired prefixes. Larger ranges use a compact ordered manifest after
// the paged seal. Neither strategy holds a connection across admissions.
type tokenGapRead struct {
	window                        TokenMeterState
	more, complete, cut           bool
	rows                          []TokenMeterObservation
	snapshot                      tokenGapTotals
	failure                       string
	paged, retryPage, restartSeal bool
	wire                          tokenGapWire
}

func (m *Monitor) tokenGapSnapshotLimit() int {
	if n := m.cfg.TokenMeterPageSize; n > 0 {
		return min(n, tokenMeterPageLimit)
	}
	return tokenMeterPageLimit
}

func (m *Monitor) tokenGapReadPage(ctx context.Context, s TokenMeterState, p tokenGapProof, take int, now int64, sample *tokenMeterTaskTiming) (tokenGapRead, error) {
	if (p.Manifest || p.Final) && !p.Wire.valid() {
		// v85 checkpoints used a linear hash. Replay only the read-only
		// seal with the new encoding, preserving verified facts.
		return tokenGapRead{restartSeal: true}, nil
	}
	if p.Manifest {
		return m.tokenGapManifest(ctx, s, p, sample)
	}
	w := s
	if w.CursorAt == 0 && w.CursorID == 0 {
		w.CursorAt = w.WindowFrom
	}
	if w.CursorAt < s.WindowFrom || w.CursorAt >= s.WindowTo || w.CursorID < 0 {
		return tokenGapRead{}, errors.New("repair_invalid_cursor")
	}
	block := w.CursorAt - (w.CursorAt-s.WindowFrom)%tokenGapBlockSeconds
	w.WindowFrom, w.WindowTo = w.CursorAt, min(s.WindowTo, block+tokenGapBlockSeconds)
	r := tokenGapRead{window: w, paged: p.Paged}
	// Keep the first in-retention capacity probe atomic. After a
	// rejection, resume with the space that actually became available.
	// For an expired block even the first page may need a smaller slice.
	if !p.Verify && !p.Final && (w.WindowFrom < now-tokenMeterObservationRetention || p.WaitID != 0 || s.Error == "capacity" || s.CursorID > 0) {
		free, err := m.tokenHeadroom(m.tokenMeterStore().WithContext(ctx))
		if err != nil {
			return r, err
		}
		// Other lanes can consume the last slot between pages. Verify the
		// already committed prefix first, even if no further insert fits.
		if free <= 0 && p.Scan.Rows > p.Verified.Rows {
			r.cut = true
			return r, nil
		}
		take = min(take, max(1, int(free)))
	}
	query := w
	terminal := w.WindowTo == s.WindowTo && (p.Final || p.Verify && p.CutID == 0 && s.WindowTo-s.WindowFrom <= tokenGapBlockSeconds)
	remaining := p.Scan.Rows - p.Check.Rows
	if p.Final {
		remaining = p.Verified.Rows - p.Seal.Rows
	}
	if terminal && (w.CursorAt != s.WindowFrom || w.CursorID != 0) && remaining <= int64(take) {
		bound := m.tokenGapSnapshotLimit()
		r.paged = p.Paged || p.Scan.Rows > int64(bound)
		if r.paged {
			if !tokenGapFitsManifest(bound, p.Scan.Rows) {
				r.paged = p.Paged
				r.failure = "repair_snapshot_limit"
				return r, nil
			}
		} else {
			query.WindowFrom, query.CursorAt, query.CursorID = s.WindowFrom, s.WindowFrom, 0
			take = min(bound, max(take, int(p.Scan.Rows)))
		}
	}
	page, more, timing, err := m.tokenMeterPage(ctx, query, take)
	*sample = tokenSourceTiming(timing, sample.ClaimUS, len(page), take)
	if err != nil {
		sample.Failure = tokenMeterReadFailure(timing, err)
		sample.FailureStage, sample.FailureType = "source_"+timing.Stage, sample.Failure
		return r, err
	}
	r.more = more
	if more && timing.PayloadBytes > tokenMeterPageBytes {
		r.paged = true
	}
	start := time.Now()
	defer func() { sample.ProjectUS = tokenMeterMicros(time.Since(start)) }()
	r.rows = m.tokenProjectPage(s.SourceEpoch, page, now)
	if p.CutID != 0 {
		for i, o := range r.rows {
			if o.CreatedAt > p.CutAt || o.CreatedAt == p.CutAt && o.LogID >= p.CutID {
				if o.CreatedAt == p.CutAt && o.LogID == p.CutID {
					i++
				}
				r.rows, r.more = r.rows[:i], false
				break
			}
		}
	}
	if terminal && query.CursorAt == s.WindowFrom && query.CursorID == 0 {
		if more && query != w {
			// Rebased read hit the byte limit or was shortened by a
			// backup. Resume the original key, never append this prefix.
			if int64(len(page)) >= p.Scan.Rows {
				r.failure = "repair_source_changed"
			} else {
				r.paged, r.retryPage = true, true
			}
			return r, nil
		}
		if !more {
			r.complete = true
			if err := r.snapshot.include(r.rows); err != nil {
				return r, err
			}
			for len(r.rows) > 0 && (r.rows[0].CreatedAt < w.CursorAt || r.rows[0].CreatedAt == w.CursorAt && r.rows[0].LogID <= w.CursorID) {
				r.rows = r.rows[1:]
			}
		}
	}
	if p.Final && !r.complete {
		r.wire = p.Wire
		r.wire.append(page)
	}
	return r, nil
}

// All writes, including resuming a blocked key, are fenced by the same
// local transaction. A still-missing identity on a full store is a probe,
// not another failed insert. Do not signal pressure or wake expiry for it.
func (m *Monitor) tokenGapApply(tx *gorm.DB, s TokenMeterState, key string, p *tokenGapProof, rows []TokenMeterObservation, waiting bool, now int64) (added int64, reason string, paused bool, err error) {
	if waiting && len(rows) == 1 {
		blocked, err := m.tokenGapStillFull(tx, s.SourceEpoch, rows[0].LogID)
		if err != nil {
			return 0, "", false, err
		}
		if blocked {
			p.WaitID = rows[0].LogID
			return 0, "capacity_wait", true, tokenGapSaveWait(tx, s, key, *p, now, "capacity_wait")
		}
	}
	var changed int64
	if err = m.persistTokenFacts(tx, s.SourceEpoch, rows, now, &added, &changed); err != nil {
		if errors.Is(err, errTokenMeterCapacity) {
			return 0, "capacity", true, tokenGapWait(tx, s, key, *p, rows, now)
		}
		return 0, "", false, err
	}
	p.Added += added
	p.Corrected += changed
	return added, "", false, nil
}

func (m *Monitor) tokenGapCommit(tx *gorm.DB, s TokenMeterState, r tokenGapRead, now int64) (added int64, reason string, err error) {
	p, key, err := loadTokenGapProof(tx, s)
	if err != nil {
		return 0, "", err
	}
	p.Paged = p.Paged || r.paged
	waiting := p.WaitID != 0
	p.WaitID, p.WaitAfter = 0, 0
	// Repair a prefix invalidated before this claim even if the next
	// page needs space. A failed insert must not mask invalidation.
	if s.RepairSweepTo < 0 {
		s.CoverageFrom, p.Verified, p.VerifiedID = s.WindowFrom, tokenGapTotals{}, 0
		reason = tokenGapFinishPage(&s, &p, r, "repair_prefix_changed")
		return 0, reason, tokenGapSave(tx, s, key, p, now, reason)
	}
	if !p.Verify && !p.Final && !p.Manifest {
		if len(r.rows) > 0 {
			var paused bool
			added, reason, paused, err = m.tokenGapApply(tx, s, key, &p, r.rows, waiting, now)
			if err != nil || paused {
				return added, reason, err
			}
		}
		if err = p.Scan.include(r.rows); err != nil {
			return 0, "", err
		}
		if r.cut {
			p.CutAt, p.CutID = s.CursorAt, s.CursorID
		} else if r.more {
			free, err := m.tokenHeadroom(tx)
			if err != nil {
				return 0, "", err
			}
			if free <= 0 {
				tail := r.rows[len(r.rows)-1]
				p.CutAt, p.CutID = tail.CreatedAt, tail.LogID
				r.more = false
			}
		}
	}
	var guard TokenMeterState
	if err := tokenMeterOwned(tx, s).Select("repair_sweep_to").Take(&guard).Error; err != nil {
		return 0, "", err
	}
	switch {
	case guard.RepairSweepTo < 0 || p.Verify && guard.RepairSweepTo != s.WindowTo:
		reason = "repair_prefix_changed"
	case r.restartSeal:
		s.CursorAt, s.CursorID = s.WindowFrom, 0
		p.Manifest, p.Final, p.Seal, p.Wire = false, true, tokenGapTotals{}, tokenGapWire{}
		return 0, "", tokenGapSave(tx, s, key, p, now, "")
	case r.retryPage || strings.HasPrefix(r.failure, "repair_snapshot_"):
		// Keep the exact checkpoint. Only retry the compact witness when
		// its source capabilities, budget or timeout allow it.
		return 0, r.failure, tokenGapSave(tx, s, key, p, now, r.failure)
	case r.failure != "":
		reason = r.failure
	case p.Manifest:
		if !r.complete || p.Seal != p.Verified || p.Wire.Rows != p.Verified.Rows || r.wire.Rows != p.Wire.Rows || r.wire.Digest != p.Wire.top() {
			reason = "repair_source_changed"
		}
	case p.Final:
		p.Wire = r.wire
		if err := p.Seal.include(r.rows); err != nil {
			return 0, "", err
		}
	case p.Verify:
		same, err := tokenGapCompare(tx, r.window, r.rows, r.more, p)
		if err != nil {
			return 0, "", err
		}
		if !same {
			reason = "repair_identity_mismatch"
		} else if err = p.Check.include(r.rows); err != nil {
			return 0, "", err
		}
	}
	if guard.RepairSweepTo < 0 {
		s.CoverageFrom, p.Verified, p.VerifiedID = s.WindowFrom, tokenGapTotals{}, 0
	}
	reason = tokenGapFinishPage(&s, &p, r, reason)
	return added, reason, tokenGapSave(tx, s, key, p, now, reason)
}

// Rows through (CoverageFrom, VerifiedID) may be lawfully retired even
// when the next debit has the very same second. Never advance Through
// from independent pages: it requires a fresh single-statement witness.
func tokenGapFinishPage(s *TokenMeterState, p *tokenGapProof, r tokenGapRead, reason string) string {
	switch {
	case reason != "":
	case p.Manifest:
		s.Through, s.CursorAt, p.Manifest = s.WindowTo, s.WindowTo, false
	case r.more:
		tail := r.rows[len(r.rows)-1]
		s.CursorAt, s.CursorID = tail.CreatedAt, tail.LogID
	case p.Final:
		s.CursorAt, s.CursorID = r.window.WindowTo, 0
		if r.window.WindowTo == s.WindowTo {
			switch {
			case p.Seal != p.Verified || r.complete && r.snapshot != p.Verified:
				reason = "repair_source_changed"
			case r.complete:
				s.Through, p.Final = s.WindowTo, false
			case p.Wire.Rows != p.Seal.Rows:
				// Upgrade an in-flight v85 seal without hashes. Repeat
				// only that read-only pass, not the original writes.
				s.CursorAt, p.Seal, p.Wire = s.WindowFrom, tokenGapTotals{}, tokenGapWire{}
			default:
				p.Manifest, p.Final = true, false
			}
		}
	case !p.Verify:
		p.Verify = true
		s.CursorAt, s.CursorID = max(s.WindowFrom, s.CoverageFrom), p.VerifiedID
	case p.Scan != p.Check:
		reason = "repair_totals_mismatch"
	case p.Check.MissingQuota > 0:
		reason = "repair_missing_quota"
	case p.CutID > 0:
		s.CursorAt, s.CursorID, s.CoverageFrom = p.CutAt, p.CutID, p.CutAt
		p.Verified, p.VerifiedID, p.Verify, p.FailedMissing = p.Check, p.CutID, false, 0
		p.CutAt, p.CutID = 0, 0
	default:
		if r.window.WindowTo == s.WindowTo && s.WindowTo-s.WindowFrom <= tokenGapBlockSeconds && !p.Paged {
			if !r.complete || r.snapshot != p.Check {
				reason = "repair_source_changed"
				break
			}
			s.Through = s.WindowTo
		}
		s.CursorAt, s.CursorID, s.CoverageFrom = r.window.WindowTo, 0, r.window.WindowTo
		p.Verified, p.VerifiedID, p.Verify, p.FailedMissing = p.Check, 0, false, 0
		if r.window.WindowTo == s.WindowTo && s.Through != s.WindowTo {
			p.Final = true
			s.CursorAt = s.WindowFrom
		}
	}
	if reason != "" {
		if reason == "repair_source_changed" || p.Final || p.Manifest {
			s.CoverageFrom, p.Verified, p.VerifiedID = s.WindowFrom, tokenGapTotals{}, 0
		}
		if reason == "repair_missing_quota" {
			p.FailedMissing = p.Check.MissingQuota
		}
		s.CursorAt, s.CursorID = max(s.WindowFrom, s.CoverageFrom), p.VerifiedID
		p.Scan, p.Check, p.Verify = p.Verified, p.Verified, false
		p.CutAt, p.CutID = 0, 0
		p.Final, p.Seal = false, tokenGapTotals{}
		p.Manifest, p.Paged, p.Wire = false, false, tokenGapWire{}
		p.Restarts++
	}
	return reason
}

func (m *Monitor) tokenGapStillFull(tx *gorm.DB, epoch string, id int64) (bool, error) {
	var known int64
	if err := tx.Model(&TokenMeterObservation{}).Where("source_epoch=? AND log_id=?", epoch, id).Count(&known).Error; err != nil || known > 0 {
		return false, err
	}
	free, err := m.tokenHeadroom(tx)
	return free <= 0, err
}

// persistTokenFacts checks capacity before its first mutation. Record
// the first absent identity under the same ownership and write lock.
// An unrelated write cannot wake the selector or move the page key.
func tokenGapWait(tx *gorm.DB, s TokenMeterState, key string, p tokenGapProof, rows []TokenMeterObservation, now int64) error {
	ids := make([]int64, len(rows))
	for i, o := range rows {
		ids[i] = o.LogID
	}
	var found []int64
	if err := tx.Model(&TokenMeterObservation{}).Where("source_epoch=? AND log_id IN ?", s.SourceEpoch, ids).Pluck("log_id", &found).Error; err != nil {
		return err
	}
	known := make(map[int64]bool, len(found))
	for _, id := range found {
		known[id] = true
	}
	for _, id := range ids {
		if !known[id] {
			p.WaitID = id
			return tokenGapSaveWait(tx, s, key, p, now, "capacity")
		}
	}
	return errTokenMeterCapacity
}

func tokenGapSaveWait(tx *gorm.DB, s TokenMeterState, key string, p tokenGapProof, now int64, reason string) error {
	// Do not overwrite concurrent prefix invalidation with a
	// capacity checkpoint. Roll back and retry the fenced page.
	var guard TokenMeterState
	if err := tokenMeterOwned(tx, s).Select("repair_sweep_to").Take(&guard).Error; err != nil {
		return err
	}
	if guard.RepairSweepTo < 0 {
		return errTokenMeterCapacity
	}
	p.WaitAfter = now + tokenGapProbeInterval
	return tokenGapSave(tx, s, key, p, now, reason)
}

func (p tokenGapProof) probeAfter(s TokenMeterState) int64 {
	next := p.WaitAfter
	if next == 0 {
		next = s.LastFailure + tokenGapProbeInterval
	}
	if s.Error == "capacity_recheck" {
		return next - tokenGapProbeInterval + tokenMeterSealDelay
	}
	return next
}

// Suppress repeated claims across restarts. A capacity rejection applies
// to the first uncommitted identity only. Never gate a verification read
// on free space: it may be the very read that releases the previous slice.
func (m *Monitor) tokenGapReady(ctx context.Context, target TokenMeterState, now int64) bool {
	db := m.tokenMeterStore().WithContext(ctx)
	var s TokenMeterState
	q := db.Where("source_epoch=? AND task=? AND window_from=? AND window_to=? AND COALESCE(through,0)<window_to",
		target.SourceEpoch, target.Task, target.WindowFrom, target.WindowTo).Limit(1).Find(&s)
	if q.Error != nil || q.RowsAffected != 1 {
		return false
	}
	if s.Error == "capacity" || s.Error == "capacity_recheck" {
		free, err := m.tokenHeadroom(db)
		if err != nil {
			return false
		}
		if free > 0 {
			return true
		}
		// A concurrent writer may have taken the last slot after the
		// admission check. A previous page can still be signed off.
		p, _, err := loadTokenGapProof(db, s)
		if err != nil {
			return false
		}
		if p.Verify || p.Final || p.Manifest || p.Scan.Rows > p.Verified.Rows || s.RepairSweepTo < 0 {
			return true
		}
		// A write overlapping this interval permits an early recheck.
		// A source-only delete/move/type correction has no local write:
		// allow one low-priority probe every three hours in that case.
		if next := p.probeAfter(s); next <= now || next > now+tokenGapProbeInterval {
			return true
		}
		if p.WaitID == 0 {
			// A checkpoint written before blocked identities were saved.
			return s.LastFailure <= now-60 || s.LastFailure > now
		}
		var existing int64
		return db.Model(&TokenMeterObservation{}).Where("source_epoch=? AND log_id=?", s.SourceEpoch, p.WaitID).Count(&existing).Error == nil && existing == 1
	}
	if !strings.HasPrefix(s.Error, "repair_") {
		return true
	}
	p, _, err := loadTokenGapProof(db, s)
	if err != nil {
		return false
	}
	if s.Error == "repair_snapshot_limit" {
		bound := m.tokenGapSnapshotLimit()
		if (p.Paged || p.Scan.Rows > int64(bound)) && !tokenGapFitsManifest(bound, p.Scan.Rows) {
			return false
		}
	}
	if s.LastFailure <= now-tokenMeterSealDelay || s.LastFailure > now {
		return true
	}
	return !strings.HasPrefix(s.Error, "repair_snapshot_") && p.Restarts < 3
}

func (m *Monitor) runTokenGapSlot(ctx context.Context, now time.Time, limit int) bool {
	target, ok := m.tokenGapTarget(now)
	if !ok || ctx.Err() != nil || m.tokenMeterMigrating.Load() {
		return false
	}
	take, err := m.tokenAdmitPage(ctx, "gap", min(limit, m.tokenGapSnapshotLimit()), now)
	if err != nil || take <= 0 || !m.tokenGapReady(ctx, target, now.Unix()) {
		return false
	}
	start := time.Now()
	s, owned, err := m.claimTokenMeter(ctx, target)
	if err != nil {
		m.recordTokenMeterTiming("gap", tokenMeterTaskTiming{Failure: "local_claim", FailureType: localWriteFailureType(err)})
		return false
	}
	if !owned {
		return false
	}
	sample := tokenMeterTaskTiming{ClaimUS: tokenMeterMicros(time.Since(start))}
	committed := false
	defer func() {
		if !committed {
			m.releaseTokenMeter(ctx, s, sample.Failure)
		}
		m.recordTokenMeterTiming("gap", sample)
		if sample.Failure != "" {
			m.tokenPauseLane("gap", now)
		}
	}()
	if err := m.tokenMeterDiskRoom(); err != nil {
		sample.Failure, sample.FailureType = "capacity", "disk_capacity"
		return true
	}
	p, _, err := loadTokenGapProof(m.tokenMeterStore().WithContext(ctx), s)
	if err != nil {
		sample.Failure = "repair_invalid_checkpoint"
		return true
	}
	read, err := m.tokenGapReadPage(ctx, s, p, take, now.Unix(), &sample)
	if err != nil {
		if sample.Failure == "" {
			sample.Failure = "repair_invalid_cursor"
		}
		return true
	}
	start = time.Now()
	var added int64
	var reason string
	stats, err := m.tokenMeterLocalWriteWithStats(ctx, func(tx *gorm.DB) error {
		var writeErr error
		added, reason, writeErr = m.tokenGapCommit(tx, s, read, now.Unix())
		return writeErr
	})
	sample.WriteUS = tokenMeterMicros(time.Since(start))
	sample.writeResult(stats, len(read.rows), err)
	if err != nil {
		sample.Failure = "local_commit"
		if errors.Is(err, errTokenMeterCapacity) {
			sample.Failure = "capacity"
			m.tokenMeterLifecycle.pressureDue.Store(true)
		}
		return true
	}
	committed = true
	sample.Failure = reason
	if reason == "capacity" {
		sample.FailureType = "capacity"
		m.tokenMeterLifecycle.pressureDue.Store(true)
	}
	m.recordTokenFlow(added, tokenExpiry{})
	return true
}

// Only the bounded, non-secret aggregates are exposed. Keep the exact
// identity chain and the page's log ID out of the health response.
func (m *Monitor) tokenGapHealth(db *gorm.DB, h map[string]any, now time.Time) error {
	status := map[string]any{"status": "selector_unavailable", "timing": m.tokenMeterLastTiming("gap")}
	h["repair_reconciliation"] = status
	target, ok := m.tokenGapTarget(now)
	if !ok {
		return nil
	}
	return db.Transaction(func(tx *gorm.DB) error {
		var s TokenMeterState
		q := tx.Where("source_epoch=? AND task=? AND window_from=? AND window_to=?", target.SourceEpoch, target.Task, target.WindowFrom, target.WindowTo).Limit(1).Find(&s)
		if q.Error != nil || q.RowsAffected == 0 {
			return q.Error
		}
		p, _, err := loadTokenGapProof(tx, s)
		if err != nil {
			return err
		}
		state := "awaiting_rescan"
		switch {
		case s.Through == s.WindowTo:
			state = "reconciled"
		case s.Error != "":
			state = "unverified"
		case p.Final || p.Manifest:
			state = "confirming_source"
		case p.Verify:
			state = "verifying"
		case s.CursorAt > 0:
			state = "rescanning"
		}
		status["from"], status["to"], status["cursor_at"] = s.WindowFrom, s.WindowTo, s.CursorAt
		status["status"], status["last_error"], status["restarts"] = state, s.Error, p.Restarts
		if p.Final || p.Manifest {
			status["source_checked"] = p.Seal.Rows
		}
		switch s.Error {
		case "repair_snapshot_limit":
			status["resume_when"] = "page_can_return_boundary_witnesses"
		case "repair_snapshot_unavailable":
			status["resume_when"] = "consistent_read_and_ordered_hash_available"
		case "repair_snapshot_timeout":
			status["resume_when"] = "snapshot_within_one_second"
		case "capacity", "capacity_recheck":
			status["resume_when"] = "space_identity_or_source_recheck"
			status["next_source_check"] = p.probeAfter(s)
		}
		status["inserted"], status["corrected"] = p.Added, p.Corrected
		status["scanned"], status["matched"] = p.Scan.Rows, p.Check.Rows
		status["missing_quota"], status["verified_before"] = max(p.FailedMissing, p.Check.MissingQuota), s.CoverageFrom
		return nil
	})
}
