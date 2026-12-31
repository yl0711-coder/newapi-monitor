package monitor

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"time"

	"gorm.io/gorm"
)

// The ordinary assessor sets NextPhase to 1..4 after publishing. Source
// corrections reset it to zero. A proven rebind can preserve the published
// business decision. Other pending corrections need the ordinary assessor.
const (
	tokenMeterReceiptAwaitingFinding = -1
	tokenMeterReboundFacts           = -2
)

// One pressure turn can make room for at most half a source page.
const tokenPressureRows = tokenMeterPageLimit / 2

type tokenExpiry struct {
	Deleted, Deferred int64
}

func (n tokenExpiry) handled() int64 { return n.Deleted + n.Deferred }

// Scheduled work consumes a slot even if its receipt still needs a finding.
func (m *Monitor) expireTokenMeterObservations(ctx context.Context, cutoff int64) (int64, error) {
	n, err := m.runTokenExpiry(ctx, cutoff, false)
	return n.handled(), err
}

// Capacity admission depends only on slots actually freed by a commit.
func (m *Monitor) expireTokenMeterBatch(ctx context.Context, cutoff int64, pressure bool) (int64, error) {
	n, err := m.runTokenExpiry(ctx, cutoff, pressure)
	return n.Deleted, err
}

func (m *Monitor) runTokenExpiry(ctx context.Context, cutoff int64, pressure bool) (tokenExpiry, error) {
	// Preserve the 1,000-row budget, but release the shared writer between
	// chunks. Receipt evidence, counters and removal stay atomic per row.
	turn := time.Now()
	var total tokenExpiry
	limit := int64(1000)
	// A capacity failure is on the shared source path. Reclaim at most
	// one half-page per turn and let the next scan retry the fenced page.
	// Scheduled cleanup keeps the original independent budget.
	chunk := int64(50)
	if pressure {
		limit = tokenPressureRows
		switch m.tokenMeterLifecycle.backupPhase.Load() {
		case backupIntegrity, backupDigest, backupPublish, backupCheckpoint:
			chunk = 4
		case backupSnapshot:
			chunk = 16
		default:
			if m.tokenWALSize() >= 16<<20 {
				chunk = 12
			}
		}
	} else if m.cfg.TokenMeterMaxObservations > tokenMeterDefaultObservationLimit {
		// Seven days at ~8/s leave over 7,000 rows per scheduled turn.
		// Amortize WAL commits only on explicitly larger stores. Keep the
		// original small chunks for pressure recovery and contested writes.
		chunk = 200
	}
	for scanned := 0; total.handled() < limit && scanned < 8; {
		started := time.Now()
		take := min(chunk, limit-total.handled())
		n, more, err := m.nextTokenExpiry(ctx, cutoff, pressure, take)
		if err != nil {
			return total, err
		}
		total.Deleted += n.Deleted
		total.Deferred += n.Deferred
		m.recordTokenFlow(0, n)
		if !more {
			break
		}
		if n.handled() < take {
			scanned++
			if pressure && scanned == 8 {
				m.tokenMeterLifecycle.pressureDue.Store(true)
			}
		}
		if pressure {
			// Admission already failed. Return the exact committed count and
			// leave the same source page fenced for the next worker turn.
			if stats := time.Since(started); stats > time.Second || time.Since(turn) > 4*time.Second {
				m.tokenMeterLifecycle.pressureDue.Store(true)
				break
			} else if stats >= 450*time.Millisecond {
				chunk = max(4, chunk/2)
			} else if stats < 150*time.Millisecond && chunk < 16 {
				chunk += 2
			}
		}
		if n.Deferred > 0 || time.Since(started) >= 500*time.Millisecond {
			chunk = min(chunk, 50)
		}
	}
	if pressure && total.handled() == limit {
		m.tokenMeterLifecycle.pressureDue.Store(true)
	}
	return total, nil
}

// These hints bound the search for an eligible debit. They are not
// collection cursors. A restart or a complete pass restarts at the oldest
// row. Both the evidence selection and deletion recheck the full predicate
// in the same write transaction, including for rows changed since the seek.
type tokenExpiryKey struct{ At, ID int64 }

func (m *Monitor) nextTokenExpiry(ctx context.Context, cutoff int64, pressure bool, take int64) (tokenExpiry, bool, error) {
	l := &m.tokenMeterLifecycle
	slot := 0
	if pressure {
		slot = 1
	}
	l.mu.Lock()
	lo := l.expiry[slot]
	l.mu.Unlock()
	var hi []tokenExpiryKey
	err := m.tokenMeterStore().WithContext(ctx).Raw(`SELECT created_at AS at,rowid AS id FROM token_meter_observations INDEXED BY idx_tm_obs_time
 WHERE created_at<? AND (created_at,rowid)>(?,?) ORDER BY created_at,rowid LIMIT 1 OFFSET 2047`, cutoff, lo.At, lo.ID).Scan(&hi).Error
	if err != nil {
		return tokenExpiry{}, false, err
	}
	end := tokenExpiryKey{At: cutoff}
	if len(hi) > 0 {
		end = hi[0]
	}
	n, err := m.expireTokenMeterChunk(ctx, cutoff, pressure, take, lo, end)
	if err != nil || n.handled() == take {
		return n, true, err
	}
	more := len(hi) > 0
	if !more {
		end = tokenExpiryKey{}
	}
	l.mu.Lock()
	l.expiry[slot] = end
	l.mu.Unlock()
	return n, more, nil
}

// Both receipt inspection and removal use the same bounded predicate.
func (m *Monitor) tokenExpiryWindow(cutoff int64, pressure bool, take int64, lo, hi tokenExpiryKey) (string, []any) {
	batch := `SELECT o.rowid FROM token_meter_observations o INDEXED BY idx_tm_obs_time
 WHERE (o.created_at,o.rowid)>(?,?) AND (o.created_at,o.rowid)<=(?,?) AND o.created_at<?
 AND (o.created_at<? OR o.next_phase IS NOT ?)`
	if pressure {
		// Space pressure is never a reason to discard pending work.
		// A legacy timestamp alone on an already checked, empty row is
		// not a real queued comparison. Never discard pending source facts,
		// an active wake, or a policy/receipt ticket under capacity pressure.
		batch += " AND NOT " + tokenPendingAnySQL + ` AND (COALESCE(o.next_check_at,0) IN (0,9223372036854775807)
   OR (COALESCE(o.first_checked_at,0)=0 AND COALESCE(o.next_phase,0)=0 AND COALESCE(o.input_hash,'')=''
    AND COALESCE(o.usage_json,'')='' AND COALESCE(o.check_hash,'')='' AND COALESCE(o.vendor_json,'')=''))`
	} else {
		// Do not expire an actual source debit awaiting its first
		// decision, even when the live cursor is days behind. Revisions
		// and receipt-backed facts must still reach the bridge below.
		batch += " AND NOT (COALESCE(o.checked_at,0)=0 AND COALESCE(o.first_checked_at,0)=0 AND COALESCE(o.check_hash,'')='' AND COALESCE(o.vendor_json,'')='' AND (o.next_check_at>0 OR COALESCE(o.input_hash,'')<>'' OR COALESCE(o.usage_json,'')<>''))"
		// A timer is outstanding until a guarded comparison consumes it.
		// Neither age nor the time of the first decision proves that the
		// final peer comparison ran. Keep priority tickets in these phases too.
		batch += " AND NOT (COALESCE(o.next_phase,0) BETWEEN 1 AND 3 AND COALESCE(o.next_check_at,0) BETWEEN 1 AND 9223372036854775806)"
		// A due policy or reference cannot expire before its decision.
		// Unchecked receipts still use the existing frozen-evidence bridge.
		batch += " AND (o.wake_reasons & ?)=0 AND NOT (COALESCE(o.checked_at,0)>0 AND (o.next_check_at=2 OR (o.next_check_at=1 OR o.wake_reasons<>0) AND o.wake_reasons<>?))"
	}
	// A policy scan can still own the next chunk, even before those
	// rows receive individual tickets. Protect linked controls until
	// a queued peer fanout has visited their window too.
	batch += ` AND NOT EXISTS (SELECT 1 FROM token_meter_states AS p
 WHERE p.source_epoch=o.source_epoch AND p.task GLOB 'rules/*' AND p.through=0
 AND o.log_id>p.cursor_id AND o.log_id<=p.window_to)
 AND (o.link_status IS NOT 'linked' OR NOT EXISTS (SELECT 1 FROM token_meter_states AS p
 WHERE p.source_epoch=o.source_epoch AND p.task GLOB 'peer/*' AND o.created_at BETWEEN p.window_from AND p.window_to))`
	args := []any{lo.At, lo.ID, hi.At, hi.ID, cutoff, cutoff - (90-7)*86400, tokenMeterReceiptAwaitingFinding}
	if !pressure {
		args = append(args, tokenWakeEntry|tokenWakeReadRetry, tokenWakeVendor)
	}
	// Only the explicitly selected, recently active five-minute block is
	// still needed for its second read. Completed blocks and an abandoned
	// selector retain the ordinary seven-day expiry policy.
	if m.cfg.TokenMeterRepairGap != "" {
		now := cutoff + tokenMeterObservationRetention
		if s, ok := m.tokenGapTarget(time.Unix(now, 0)); ok {
			batch += ` AND NOT EXISTS (SELECT 1 FROM token_meter_states g WHERE g.source_epoch=? AND g.task=?
 AND g.window_from=? AND g.window_to=? AND g.through<g.window_to AND g.last_success>=? AND g.source_epoch=o.source_epoch
 AND (o.created_at,o.log_id)>(COALESCE(NULLIF(g.coverage_from,0),g.window_from),
 COALESCE((SELECT v.repair_sweep_to FROM token_meter_states v WHERE v.source_epoch=g.source_epoch AND v.task>=? AND v.task<? LIMIT 1),0))
 AND o.created_at<MIN(g.window_to,COALESCE(NULLIF(g.coverage_from,0),g.window_from)+?))`
			args = append(args, s.SourceEpoch, s.Task, s.WindowFrom, s.WindowTo, now-600, tokenGapProofPrefix(s), tokenGapProofPrefix(s)+"~", tokenGapBlockSeconds)
		}
	}
	return batch + " ORDER BY o.created_at,o.rowid LIMIT ?", append(args, take)
}

func (m *Monitor) expireTokenMeterChunk(ctx context.Context, cutoff int64, pressure bool, take int64, lo, hi tokenExpiryKey) (tokenExpiry, error) {
	batch, args := m.tokenExpiryWindow(cutoff, pressure, take, lo, hi)
	evidenceCutoff := cutoff - (90-7)*86400
	var counts tokenExpiry
	var selectUS, deleteUS int64
	stats, err := m.tokenMeterLocalWriteWithStats(ctx, func(tx *gorm.DB) error {
		start := time.Now()
		var witnesses []struct {
			RowID       int64
			HasFinding  bool
			SiteRecheck bool
			TokenMeterObservation
		}
		err := tx.Raw(`SELECT o.rowid AS row_id,o.source_epoch,o.log_id,o.created_at,o.user_id,o.group_name,o.channel_id,o.model,o.mapped_model,
 o.protocol,o.supplier,o.key_id,o.request_hmac,o.previous_key_id,o.previous_hmac,o.vendor_json,f.log_id IS NOT NULL AS has_finding,
 (COALESCE(o.checked_at,0)=0 AND o.next_phase IS NOT ? AND
 (f.log_id IS NOT NULL OR o.first_checked_at>0 OR COALESCE(o.check_hash,'')<>'')) AS site_recheck
 FROM (`+batch+`) b CROSS JOIN token_meter_observations o ON o.rowid=b.rowid
 LEFT JOIN token_meter_findings f ON f.source_epoch=o.source_epoch AND f.log_id=o.log_id AND f.current=1
 WHERE o.created_at>=? AND (site_recheck OR (COALESCE(o.vendor_json,'')<>'' AND o.vendor_json IS NOT f.vendor_json)
 OR (f.vendor_json<>'' AND json_valid(f.evidence_json) AND (o.key_id IS NOT json_extract(f.evidence_json,'$.identity.key_id')
 OR o.previous_key_id IS NOT COALESCE(json_extract(f.evidence_json,'$.identity.previous_key_id'),''))))`,
			append(append([]any{tokenMeterReboundFacts}, args...), evidenceCutoff)...).Scan(&witnesses).Error
		if err != nil {
			return err
		}
		selectUS += tokenMeterMicros(time.Since(start))
		var deferred []int64
		for _, w := range witnesses {
			if w.SiteRecheck {
				deferred = append(deferred, w.RowID)
				continue
			}
			if w.HasFinding {
				saved, err := freezeTokenMeterReceiptBridge(tx, m.tokenMeterMainTx(tx), w.TokenMeterObservation)
				if err != nil {
					return err
				}
				if saved {
					continue
				}
			}
			// A new consumption or corrected request may have precise receipts
			// but no matching published decision yet. The ordinary assessor
			// publishes those documents even for a non-candidate.
			if w.Supplier == "" && w.VendorJSON != "" {
				w.Supplier, err = tokenMeterSupplierAt(m.tokenMeterMainTx(tx), w.ChannelID, w.CreatedAt)
				if err != nil {
					return err
				}
			}
			live, err := tokenMeterVendorReceipts(w.TokenMeterObservation)
			if err != nil {
				return err
			}
			if len(live) > 0 {
				deferred = append(deferred, w.RowID)
			}
		}
		start = time.Now()
		deleted, err := deleteTokenExpiryBatch(tx, batch, args, deferred)
		deleteUS += tokenMeterMicros(time.Since(start))
		if err != nil {
			return err
		}
		counts = tokenExpiry{Deleted: deleted, Deferred: int64(len(deferred))}
		if len(deferred) == 0 {
			return nil
		}
		return tx.Model(&TokenMeterObservation{}).Where("rowid IN ?", deferred).
			Updates(map[string]any{"next_phase": tokenMeterReceiptAwaitingFinding, "next_check_at": gorm.Expr("CASE WHEN next_check_at=2 THEN 2 ELSE 1 END"), "work_version": gorm.Expr("work_version+1")}).Error
	})
	if err != nil || stats.Body+stats.Finish >= 250*time.Millisecond {
		slog.Warn("Token expiry timing", "select_us", selectUS, "delete_us", deleteUS, "take", take, "stage", stats.Stage, "body_us", stats.Body.Microseconds(), "finish_us", stats.Finish.Microseconds(), "failure", localWriteFailureType(err))
	}
	if err != nil {
		return tokenExpiry{}, err
	}
	return counts, nil
}

// Cleanup can span multiple source epochs after a source switch. Use the
// identities actually deleted in this transaction to invalidate a verifier.
func deleteTokenExpiryBatch(tx *gorm.DB, batch string, args []any, deferred []int64) (int64, error) {
	query := "DELETE FROM token_meter_observations WHERE rowid IN (" + batch + ")"
	if len(deferred) > 0 {
		query += " AND rowid NOT IN ?"
		args = append(args, deferred)
	}
	var deleted []struct {
		SourceEpoch string
		CreatedAt   int64
		LogID       int64
	}
	if err := tx.Raw(query+" RETURNING source_epoch,created_at,log_id", args...).Scan(&deleted).Error; err != nil {
		return 0, err
	}
	type span struct{ from, firstID, to, lastID int64 }
	spans := make(map[string]span)
	for _, row := range deleted {
		s, ok := spans[row.SourceEpoch]
		if !ok {
			s = span{row.CreatedAt, row.LogID, row.CreatedAt, row.LogID}
		} else {
			if row.CreatedAt < s.from || row.CreatedAt == s.from && row.LogID < s.firstID {
				s.from, s.firstID = row.CreatedAt, row.LogID
			}
			if row.CreatedAt > s.to || row.CreatedAt == s.to && row.LogID > s.lastID {
				s.to, s.lastID = row.CreatedAt, row.LogID
			}
		}
		spans[row.SourceEpoch] = s
	}
	for epoch, s := range spans {
		if err := invalidateTokenGapPrefix(tx, epoch, s.from, s.firstID, s.to, s.lastID, true); err != nil {
			return 0, err
		}
	}
	return int64(len(deleted)), nil
}

func freezeTokenMeterReceiptBridge(tx, main *gorm.DB, o TokenMeterObservation) (bool, error) {
	var f TokenMeterFinding
	if err := tx.Where("source_epoch=? AND log_id=? AND current=1", o.SourceEpoch, o.LogID).Take(&f).Error; err != nil {
		return false, err
	}
	prior, err := tokenMeterFrozenVendorIdentity(f)
	if errors.Is(err, errTokenMeterVendorBinding) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	owner, err := tokenMeterSupplierAt(main, o.ChannelID, o.CreatedAt)
	if err != nil || owner == "" || owner != prior.Supplier || (o.Supplier != "" && o.Supplier != owner) ||
		prior.UserID != o.UserID || prior.GroupName != o.GroupName || prior.ChannelID != o.ChannelID ||
		prior.CreatedAt != o.CreatedAt || prior.Model != o.Model || prior.MappedModel != o.MappedModel || prior.Protocol != o.Protocol {
		return false, err
	}
	o.Supplier = owner
	receipts, err := tokenMeterRebindReceipts(prior, o)
	if err != nil {
		return false, err
	}
	live, err := tokenMeterVendorReceipts(o)
	if err != nil {
		return false, err
	}
	overlap := tokenMeterHasRequestDigest(o, prior.KeyID, prior.RequestHMAC) || tokenMeterHasRequestDigest(o, prior.PreviousKeyID, prior.PreviousHMAC)
	if !overlap {
		// Several exact source reads can complete before this expiry. In
		// that case require a surviving, independently bound receipt with
		// the original request digest and both original document references.
		archived, err := tokenMeterVendorReceipts(prior)
		if err != nil || !tokenMeterSharesReceiptOrigin(live, archived) {
			return false, err
		}
		// Once the request has been proven, carry every frozen document,
		// including conflicts the later projection may not contain.
		receipts = tokenMeterAdvanceReceiptKey(archived, o)
	}
	ambiguous := func(r tokenMeterVendorReceipt) bool { return r.Ambiguous }
	knownAmbiguity := slices.ContainsFunc(receipts, ambiguous) || slices.ContainsFunc(live, ambiguous)
	for _, r := range live {
		receipts, _ = tokenMeterMergeReceipt(receipts, r)
	}
	if len(receipts) == 0 {
		return false, nil
	}
	if knownAmbiguity {
		for i := range receipts {
			receipts[i].Ambiguous = true
		}
	}
	o.VendorJSON = tokenMeterProjectionJSON(receipts)
	if err := tokenMeterWriteVendorProof(&f, o); err != nil {
		return false, err
	}
	if err := tx.Raw(`SELECT json_set(?, '$.identity.key_id', ?, '$.identity.request_hmac', ?,
 '$.identity.previous_key_id', ?, '$.identity.previous_request_hmac', ?)`, f.EvidenceJSON, o.KeyID, o.RequestHMAC, o.PreviousKeyID, o.PreviousHMAC).Scan(&f.EvidenceJSON).Error; err != nil {
		return false, err
	}
	// Preserve the decision's publication time, amounts, rules and notice
	// state. Only the immutable evidence revision acquires the later pair.
	return true, tokenMeterInsertVendorRevision(tx, &f)
}

func tokenMeterSharesReceiptOrigin(live, published []tokenMeterVendorReceipt) bool {
	for _, prior := range published {
		key, digest := prior.OriginKeyID, prior.OriginRequestHMAC
		if key == "" {
			key, digest = prior.KeyID, prior.RequestHMAC
		}
		if slices.ContainsFunc(live, func(r tokenMeterVendorReceipt) bool {
			return r.OriginKeyID == key && r.OriginRequestHMAC == digest && r.Kind == prior.Kind &&
				r.ReceiptSHA == prior.ReceiptSHA && r.BindingSHA == prior.BindingSHA
		}) {
			return true
		}
	}
	return false
}

// Finishing a pressure batch is a hint, not permission to drain the
// entire expiry queue. Once one batch of space is available, leave the
// rest to scheduled retention. A smaller successful replay may consume
// some of that space before this turn, in which case resume as before.
func (m *Monitor) resumeTokenPressure(ctx context.Context, now time.Time) (bool, error) {
	due := &m.tokenMeterLifecycle.pressureDue
	if !due.Swap(false) {
		return false, nil
	}
	free, err := m.tokenHeadroom(m.tokenMeterStore().WithContext(ctx))
	if err != nil {
		due.Store(true)
		return false, err
	}
	if free >= tokenPressureRows {
		return false, nil
	}
	_, err = m.expireTokenMeterBatch(ctx, now.Unix()-tokenMeterObservationRetention, true)
	if err != nil {
		due.Store(true)
	}
	return true, err
}
