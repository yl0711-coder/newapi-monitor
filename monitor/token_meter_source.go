package monitor

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/yl0711-coder/newapi-monitor/internal/metering"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const tokenMeterPageLimit = 500
const tokenMeterPageBytes = 1 << 20
const tokenMeterSourceRequest = "CASE WHEN LENGTH(request_id)<=256 THEN request_id END"

// Leave the SQL projection scalar and bounded. In particular, oversized other
// values are identified at the source without transporting their contents.
const tokenMeterSourceSQL = "SELECT /*+ MAX_EXECUTION_TIME(1000) */ id,created_at,user_id,channel_id,model_name,`group`," +
	"prompt_tokens,completion_tokens,quota,is_stream," + tokenMeterSourceRequest + "," +
	"CASE WHEN LENGTH(other)<=65536 THEN other END,CASE WHEN LENGTH(other)>65536 THEN 1 ELSE 0 END " +
	"FROM logs WHERE type=2 AND created_at>=? AND created_at<? AND (created_at>? OR (created_at=? AND id>?)) " +
	"ORDER BY created_at,id LIMIT ?"

type tokenMeterSourceRow struct {
	id, at                                int64
	user, channel                         sql.NullInt64
	model, group, prompt, output, request sql.NullString
	quota                                 *int64
	stream                                *bool
	other                                 []byte
	oversize                              bool
}

func (m *Monitor) tokenMeterPage(ctx context.Context, s TokenMeterState, limit int) ([]tokenMeterSourceRow, bool, backgroundSourceReadTiming, error) {
	var page []tokenMeterSourceRow
	more := false
	var phases backgroundSourceReadTiming
	timing, err := m.withBackgroundSourceLowRead(ctx, backgroundSourceLowWaitTimeout, time.Second, func(qctx context.Context) (readErr error) {
		defer func() {
			if qctx.Err() != nil {
				readErr = errors.Join(readErr, qctx.Err())
			}
		}()
		phases.Stage = "connection"
		// Pool deltas include concurrent users. They are contention
		// signals, not per-request dial time or proof of a remote outage.
		before := m.prodDB.Stats()
		phases.PoolIdle, phases.PoolInUse, phases.PoolLimit = before.Idle, before.InUse, before.MaxOpenConnections
		start := time.Now()
		conn, err := m.prodDB.Conn(qctx)
		phases.Connection = time.Since(start)
		after := m.prodDB.Stats()
		phases.PoolWaits, phases.PoolWait = after.WaitCount-before.WaitCount, after.WaitDuration-before.WaitDuration
		if err != nil {
			return err
		}
		defer conn.Close()
		// Admission, the shared source wait and a cold connection may all
		// precede a backup transition. Size the actual SELECT at dispatch.
		switch m.tokenMeterLifecycle.backupPhase.Load() {
		case backupSnapshot, backupIntegrity, backupDigest, backupPublish, backupCheckpoint:
			limit = min(limit, 64)
		}
		phases.PageLimit = limit
		phases.Stage = "execute"
		start = time.Now()
		query := tokenMeterSourceSQL
		// Without a configured digest key a raw request identifier has no
		// consumer. Do not transfer it, even temporarily, in that case.
		if len(m.cfg.NginxEvidenceHMACKey) < 32 && len(m.cfg.NginxEvidencePreviousHMACKey) < 32 {
			query = strings.Replace(query, tokenMeterSourceRequest, "NULL", 1)
		}
		rs, err := conn.QueryContext(qctx, query, s.WindowFrom, s.WindowTo, s.CursorAt, s.CursorAt, s.CursorID, limit+1)
		phases.Execute = time.Since(start)
		if err != nil {
			return err
		}
		start = time.Now()
		defer func() { _ = rs.Close(); phases.Receive = time.Since(start) }()
		phases.Stage = "receive"
		size := 0
		for rs.Next() {
			if err := qctx.Err(); err != nil {
				return err
			}
			if len(page) == limit || len(page) >= 64 && m.tokenMeterLifecycle.backupPhase.Load() != 0 {
				// A backup may have started after the SELECT. Leave the
				// lookahead identity to the next fenced page.
				phases.PageLimit = min(phases.PageLimit, len(page))
				more = true
				break
			}
			var row tokenMeterSourceRow
			if err := rs.Scan(&row.id, &row.at, &row.user, &row.channel, &row.model, &row.group, &row.prompt, &row.output, &row.quota, &row.stream, &row.request, &row.other, &row.oversize); err != nil {
				phases.Stage = "decode"
				return err
			}
			size += len(row.other) + len(row.model.String) + len(row.group.String) + len(row.request.String) + 96
			phases.PayloadBytes = size
			if len(page) > 0 && size > tokenMeterPageBytes {
				more = true
				break
			}
			page = append(page, row)
		}
		if err := rs.Err(); err != nil {
			return err
		}
		return rs.Close()
	})
	phases.Wait, phases.Query = timing.Wait, timing.Query
	if phases.Stage != "" {
		timing = phases
	}
	return page, more, timing, err
}

func tokenMeterNumber(raw sql.NullString) json.RawMessage {
	if !raw.Valid {
		return json.RawMessage("null")
	}
	// MySQL numeric columns arrive as decimal strings. Preserve their lexeme,
	// including an out-of-range value, until the metering parser validates it.
	return json.RawMessage(raw.String)
}

func (m *Monitor) tokenMeterObservation(epoch string, r tokenMeterSourceRow, now int64) TokenMeterObservation {
	if r.oversize {
		r.other = nil
	}
	usage := normalizeTokenMeterSnapshot(tokenMeterNumber(r.prompt), tokenMeterNumber(r.output), r.other)
	if r.oversize {
		usage.Gaps = append(usage.Gaps, "source_other_size_limit")
	}
	model, _ := cwBusinessLabel(r.model.String, 128)
	group, _ := cwBusinessGroupLabel(r.group.String, 64)
	o := TokenMeterObservation{SourceEpoch: epoch, LogID: r.id, CreatedAt: r.at, UserID: r.user.Int64, ChannelID: r.channel.Int64,
		Model: model, MappedModel: usage.MappedModel, GroupName: group, Protocol: usage.Protocol, Route: usage.Path, ConfigVersion: usage.ConfigVersion,
		Stream: r.stream, Quota: r.quota, QuotaPerUnit: usage.QuotaPerUnit, Unit: "quota", Subject: usage.BillingSource, UsageJSON: tokenMeterProjectionJSON(usage)}
	if o.Subject == "" {
		o.Subject = "unknown"
	}
	if o.MappedModel == "" && usage.Fields["is_model_mapped"].Value == "false" {
		o.MappedModel = o.Model
	}
	o.PriceJSON = tokenMeterPriceCohort(usage)
	if validNginxEvidenceLookupID(r.request.String) {
		for _, k := range []struct {
			id, key         string
			digest, version *string
		}{
			{m.cfg.NginxEvidenceHMACKeyID, m.cfg.NginxEvidenceHMACKey, &o.RequestHMAC, &o.KeyID},
			{m.cfg.NginxEvidencePreviousHMACKeyID, m.cfg.NginxEvidencePreviousHMACKey, &o.PreviousHMAC, &o.PreviousKeyID},
		} {
			if len(k.key) >= 32 && nginxEvidenceKeyIDPattern.MatchString(k.id) {
				*k.digest = nginxEvidenceIDHMAC(k.key, "oneapi-request-id", r.request.String)
				*k.version = k.id
			}
		}
	}
	o.InputHash = tokenMeterProjectionHash(o)
	o.ArrivedAt = now
	o.LinkStatus = "pending"
	o.NextCheckAt = now
	return o
}

func tokenMeterPriceCohort(usage metering.Snapshot) string {
	return tokenMeterProjectionJSON(map[string]string{"version": metering.PricingVersion, "cohort": usage.ReferencePriceKey()})
}

// persistTokenMeterPageFacts upserts one non-empty page of source facts. An
// identical replay leaves pending work, prior evidence and schedules alone; a
// corrected source row becomes due again and pulls the assess watermark back.
func (m *Monitor) persistTokenMeterPageFacts(tx *gorm.DB, epoch string, facts []TokenMeterObservation, now int64, added *int64) error {
	var changed int64
	return m.persistTokenFacts(tx, epoch, facts, now, added, &changed)
}

func (m *Monitor) persistTokenFacts(tx *gorm.DB, epoch string, facts []TokenMeterObservation, now int64, added, changed *int64) error {
	ids := make([]int64, len(facts))
	hashes := make(map[int64]string, len(facts))
	for i, o := range facts {
		ids[i] = o.LogID
		hashes[o.LogID] = o.InputHash
	}
	var old []TokenMeterObservation
	if err := tx.Select("source_epoch,log_id,created_at,user_id,channel_id,model,group_name,protocol,input_hash,excluded,link_status").Where("source_epoch=? AND log_id IN ?", epoch, ids).Find(&old).Error; err != nil {
		return err
	}
	*added = int64(len(facts) - len(old))
	// Consume capacity only for new identities. The indexed lookup above
	// and this incremental count share the cursor's write transaction.
	if err := m.tokenMeterCapacity(tx, epoch, facts, len(old)); err != nil {
		return err
	}
	// Do not bind entire unchanged pages again. Receipt reconciliation
	// still owns replays when any live or frozen receipts exist.
	unchanged := make(map[int64]bool, len(old))
	for _, p := range old {
		if p.InputHash == hashes[p.LogID] {
			unchanged[p.LogID] = true
			continue
		}
		if p.Excluded || p.LinkStatus != "linked" {
			continue
		}
		// A correction can move the control to another cohort altogether.
		if err := queueTokenMeterPeerChange(tx, p, now); err != nil {
			return err
		}
	}
	*changed = int64(len(old) - len(unchanged))
	hasReceipts, err := tokenMeterPageHasReceipts(tx, epoch)
	if err != nil {
		return err
	}
	if hasReceipts {
		if err := tokenMeterCarryPageReceipts(tx, m.tokenMeterMainTx(tx), epoch, ids, facts); err != nil {
			return err
		}
	}
	writes := facts
	if !hasReceipts && len(unchanged) > 0 {
		writes = make([]TokenMeterObservation, 0, len(facts)-len(unchanged))
		for _, o := range facts {
			if !unchanged[o.LogID] {
				writes = append(writes, o)
			}
		}
		if len(writes) == 0 {
			return nil
		}
	}
	if len(old) > len(unchanged) {
		if err := tokenAlignReplay(tx, epoch, writes, unchanged); err != nil {
			return err
		}
	}
	write := tx.Clauses(clause.OnConflict{Columns: []clause.Column{{Name: "source_epoch"}, {Name: "log_id"}}, DoUpdates: tokenMeterObservationUpserts(),
		Where: clause.Where{Exprs: []clause.Expression{clause.Expr{SQL: "input_hash<>excluded.input_hash OR (COALESCE(vendor_json,'')='' AND excluded.vendor_json<>'')"}}}}).CreateInBatches(writes, 50)
	if write.Error != nil {
		return write.Error
	}
	if hasReceipts {
		if err := tokenMeterWithdrawUnboundReceipts(tx, epoch, ids); err != nil {
			return err
		}
	}
	if write.RowsAffected == 0 {
		return nil
	}
	if *added > 0 || *changed > 0 {
		var lo, hi, firstID int64
		include := func(o TokenMeterObservation) {
			if lo == 0 || o.CreatedAt < lo || o.CreatedAt == lo && o.LogID < firstID {
				lo, firstID = o.CreatedAt, o.LogID
			}
			hi = max(hi, o.CreatedAt)
		}
		for _, o := range facts {
			if !unchanged[o.LogID] {
				include(o)
			}
		}
		for _, o := range old {
			if !unchanged[o.LogID] {
				include(o)
			}
		}
		if err := invalidateTokenGapPrefix(tx, epoch, lo, firstID, hi, 0, false); err != nil {
			return err
		}
	}
	if hasReceipts {
		if err := tokenMeterInvalidateSharedReceipts(tx, epoch, facts); err != nil {
			return err
		}
	}
	return tx.Model(&TokenMeterState{}).Where("source_epoch=? AND task='assess' AND through>?", epoch, facts[0].CreatedAt).
		Update("through", gorm.Expr("MIN(through,COALESCE((SELECT MIN(created_at) FROM token_meter_observations WHERE source_epoch=? AND checked_at=0 AND created_at>=MAX(?,token_meter_states.coverage_from) AND created_at<through),through))", epoch, facts[0].CreatedAt)).Error
}

// tokenMeterObservationUpserts lists the columns a changed source row rewrites.
func tokenMeterObservationUpserts() clause.Set {
	updates := clause.AssignmentColumns([]string{"created_at", "user_id", "channel_id", "model", "mapped_model", "group_name", "protocol", "route", "config_version", "stream", "subject", "quota", "quota_per_unit", "usage_json", "price_json", "key_id", "request_hmac", "previous_key_id", "previous_hmac", "input_hash", "vendor_json"})
	// Keep a frozen witness through an overlapping key rotation or a
	// corrected usage figure only when both rows still identify the same
	// request. Raw request identifiers are never stored here.
	const sameRequest = "(request_hmac<>'' AND ((key_id=excluded.key_id AND request_hmac=excluded.request_hmac) OR (key_id=excluded.previous_key_id AND request_hmac=excluded.previous_hmac))) OR (previous_hmac<>'' AND ((previous_key_id=excluded.key_id AND previous_hmac=excluded.request_hmac) OR (previous_key_id=excluded.previous_key_id AND previous_hmac=excluded.previous_hmac)))"
	// UsageJSON includes the normalized operands, route, mapped model and
	// pricing inputs. Compare the other source columns with NULL intact.
	// A later rotation cannot erase a correction still awaiting assessment.
	const sameSiteFacts = `created_at IS excluded.created_at AND user_id IS excluded.user_id
 AND channel_id IS excluded.channel_id AND model IS excluded.model AND group_name IS excluded.group_name
 AND stream IS excluded.stream AND quota IS excluded.quota AND usage_json IS excluded.usage_json`
	return append(updates, clause.Assignments(map[string]any{
		"checked_at": 0, "excluded": true,
		"next_check_at": gorm.Expr("CASE WHEN next_check_at IN (1,2) THEN next_check_at ELSE excluded.next_check_at END"),
		"work_version":  gorm.Expr("work_version+1"), "wake_reasons": gorm.Expr("wake_reasons | ?", tokenWakeSource),
		"next_phase":  gorm.Expr("CASE WHEN (checked_at>0 OR next_phase=?) AND ("+sameRequest+") AND "+sameSiteFacts+" THEN ? ELSE 0 END", tokenMeterReboundFacts, tokenMeterReboundFacts),
		"link_status": gorm.Expr("CASE WHEN " + sameRequest + " THEN link_status ELSE excluded.link_status END"),
		"edge_json":   gorm.Expr("CASE WHEN " + sameRequest + " THEN edge_json ELSE '' END"),
		"supplier":    gorm.Expr("CASE WHEN excluded.vendor_json<>'' THEN excluded.supplier ELSE supplier END"),
	})...)
}

func tokenMeterInitialFrom(task string, end int64) int64 {
	if task == "recent" {
		return end - 60
	}
	if task == "repair" {
		return end - tokenMeterRepairLookback
	}
	return end - 300
}

// Pin the key before starting any IO on a new provisional window. A
// failure on page one must be distinguishable from a completed range.
func (m *Monitor) tokenSourceWindow(ctx context.Context, s *TokenMeterState, end, now, claimUS int64) (int64, bool, error) {
	if s.Task == "repair" {
		ready, err := m.prepareTokenMeterRepairWindow(ctx, s, end, now)
		if err != nil {
			m.recordTokenMeterTiming(s.Task, tokenMeterTaskTiming{Failure: "local_commit", ClaimUS: claimUS, FailureStage: "repair_window", FailureType: localWriteFailureType(err)})
		}
		return s.RepairSweepTo, ready, err
	}
	if s.WindowTo > s.WindowFrom {
		return end, true, nil
	}
	from := s.Through
	if from >= end {
		return end, false, nil
	}
	s.WindowFrom, s.WindowTo = from, min(end, from+300)
	s.CursorAt, s.CursorID = from, 0
	if s.Task != "recent" {
		return end, true, nil
	}
	err := m.tokenMeterLocalWrite(ctx, func(tx *gorm.DB) error {
		q := tokenMeterOwned(tx, *s).Updates(map[string]any{"window_from": s.WindowFrom, "window_to": s.WindowTo, "cursor_at": from, "cursor_id": 0})
		if q.Error == nil && q.RowsAffected != 1 {
			return errTokenMeterLease
		}
		return q.Error
	})
	if err != nil {
		m.recordTokenMeterTiming(s.Task, tokenMeterTaskTiming{Failure: "local_commit", ClaimUS: claimUS, FailureStage: "recent_window", FailureType: localWriteFailureType(err)})
	}
	return end, err == nil, err
}

type tokenSourceProgress struct {
	pendingPage bool // the committed key still belongs to this window
	behind      bool // the window ends before this lane's target
}

func (p tokenSourceProgress) more() bool { return p.pendingPage || p.behind }

func (m *Monitor) scanTokenMeterPage(ctx context.Context, task string, now time.Time, limit int) (bool, error) {
	progress, err := m.scanTokenSourceStep(ctx, task, now, limit)
	return progress.more(), err
}

func (m *Monitor) scanTokenSourceStep(ctx context.Context, task string, now time.Time, limit int) (tokenSourceProgress, error) {
	epoch := strings.TrimSpace(m.cfg.UsageFactsHistorySourceEpoch)
	if epoch == "" || len(epoch) > 96 || m.prodDB == nil {
		m.recordTokenMeterTiming(task, tokenMeterTaskTiming{Failure: "source_unavailable"})
		return tokenSourceProgress{}, errors.New("token metering source unavailable")
	}
	end := now.Unix() / 60 * 60
	// The fast lane observes recent completions. A second cursor certifies a
	// minute only after rereading it past its ten-minute lateness allowance.
	if task == "ingest" {
		end -= tokenMeterSealDelay
	}
	start := tokenMeterInitialFrom(task, end)
	claimStarted := time.Now()
	s, ok, err := m.claimTokenMeter(ctx, TokenMeterState{Task: task, SourceEpoch: epoch, CoverageFrom: start, Through: start, CursorAt: start})
	if err != nil {
		m.recordTokenMeterTiming(task, tokenMeterTaskTiming{Failure: "local_claim", ClaimUS: tokenMeterMicros(time.Since(claimStarted)), FailureType: localWriteFailureType(err)})
	}
	if err != nil || !ok {
		return tokenSourceProgress{}, err
	}
	claimUS := tokenMeterMicros(time.Since(claimStarted))
	failure := ""
	committed := false
	defer func() {
		if !committed {
			m.releaseTokenMeter(ctx, s, failure)
		}
	}()
	end, ready, err := m.tokenSourceWindow(ctx, &s, end, now.Unix(), claimUS)
	if err != nil {
		failure = "local_commit"
	}
	if err != nil || !ready {
		return tokenSourceProgress{}, err
	}
	if err := m.tokenMeterDiskRoom(); err != nil {
		failure = "capacity"
		m.recordTokenMeterTiming(task, tokenMeterTaskTiming{Failure: failure, ClaimUS: claimUS, FailureStage: "disk_room", FailureType: "disk_capacity"})
		return tokenSourceProgress{}, err
	}
	page, more, timing, err := m.tokenMeterPage(ctx, s, limit)
	sample := tokenSourceTiming(timing, claimUS, len(page), limit)
	defer func() { sample.Failure = failure; m.recordTokenMeterTiming(task, sample) }()
	if err != nil {
		failure = tokenMeterReadFailure(timing, err)
		sample.FailureStage, sample.FailureType = "source_"+timing.Stage, failure
		return tokenSourceProgress{}, err
	}
	started := time.Now()
	facts := m.tokenProjectPage(epoch, page, now.Unix())
	sample.ProjectUS = tokenMeterMicros(time.Since(started))
	started = time.Now()
	var added int64
	writeStats, writeErr := m.tokenMeterLocalWriteWithStats(ctx, func(tx *gorm.DB) error {
		p := tokenMeterPageCursor(s, page, more, now.Unix())
		sample.LocalStep = "cursor"
		if err := tokenMeterCommit(tx, s, p); err != nil {
			return err
		}
		if task == "repair" {
			// The seal fixes the sweep's selection minute. A freshly pinned
			// sweep may still carry the previous sweep's LastSuccess.
			lastActive := max(s.LastSuccess, s.RepairSweepTo+tokenMeterSealDelay)
			if now.Unix()-lastActive > tokenMeterRepairLookback {
				marker := TokenMeterState{SourceEpoch: epoch, Task: tokenMeterRepairIdleTask}
				if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&marker).Error; err != nil {
					return err
				}
			}
		}
		sample.LocalStep = ""
		if len(facts) == 0 {
			return nil
		}
		if err := m.persistTokenMeterPageFacts(tx, epoch, facts, now.Unix(), &added); err != nil {
			sample.LocalStep = "facts"
			if errors.Is(err, errTokenMeterCapacity) {
				sample.LocalStep = "capacity"
			}
			return err
		}
		return nil
	})
	sample.WriteUS = tokenMeterMicros(time.Since(started))
	sample.writeResult(writeStats, len(facts), writeErr)
	err = writeErr
	if err != nil {
		failure = "local_commit"
		if errors.Is(err, errTokenMeterCapacity) {
			failure = "capacity"
		}
		return tokenSourceProgress{}, err
	}
	committed = true
	m.recordTokenFlow(added, tokenExpiry{})
	cursor := s.WindowTo
	if more {
		cursor = page[len(page)-1].at
	}
	sample.LagSeconds = max(int64(0), end-cursor)
	return tokenSourceProgress{pendingPage: more, behind: s.WindowTo < end}, nil
}

func tokenMeterPageCursor(s TokenMeterState, page []tokenMeterSourceRow, more bool, now int64) map[string]any {
	p := map[string]any{"window_from": s.WindowFrom, "window_to": s.WindowTo, "cursor_at": s.CursorAt, "cursor_id": s.CursorID, "last_success": now, "error": ""}
	if more {
		tail := page[len(page)-1]
		p["cursor_at"], p["cursor_id"] = tail.at, tail.id
	} else {
		p["window_from"], p["window_to"] = 0, 0
		p["cursor_at"], p["cursor_id"], p["through"] = s.WindowTo, 0, s.WindowTo
		if s.Task == "repair" {
			p["through"] = max(s.Through, s.WindowTo)
		}
	}
	return p
}

// Only corrections need this comparison. Preserve the original encoding
// when a key rotation replays identical operands from a pre-v83 row.
func tokenAlignReplay(tx *gorm.DB, epoch string, rows []TokenMeterObservation, same map[int64]bool) error {
	var ids []int64
	index := map[int64]int{}
	for i, o := range rows {
		if !same[o.LogID] {
			ids = append(ids, o.LogID)
			index[o.LogID] = i
		}
	}
	var old []TokenMeterObservation
	if err := tx.Select("log_id,usage_json").Where("source_epoch=? AND log_id IN ?", epoch, ids).Find(&old).Error; err != nil {
		return err
	}
	for _, o := range old {
		i := index[o.LogID]
		if o.UsageJSON == rows[i].UsageJSON {
			continue
		}
		v, err := tokenUsage(o.UsageJSON)
		if err != nil {
			return err
		}
		other, err := tokenUsage(rows[i].UsageJSON)
		if err != nil {
			return err
		}
		if v == other {
			rows[i].UsageJSON = o.UsageJSON
		}
	}
	return nil
}

func tokenSourceTiming(timing backgroundSourceReadTiming, claimUS int64, rows, limit int) tokenMeterTaskTiming {
	if timing.PageLimit > 0 {
		limit = timing.PageLimit
	}
	return tokenMeterTaskTiming{PoolIdle: timing.PoolIdle, PoolInUse: timing.PoolInUse, PoolLimit: timing.PoolLimit, PoolWaits: timing.PoolWaits, PoolWaitUS: tokenMeterMicros(timing.PoolWait), ClaimUS: claimUS, Rows: rows, SourceBytes: timing.PayloadBytes, PageLimit: limit, WaitUS: tokenMeterMicros(timing.Wait), SourceSQLUS: tokenMeterMicros(timing.Query), ConnectionUS: tokenMeterMicros(timing.Connection), ExecuteUS: tokenMeterMicros(timing.Execute), ReceiveUS: tokenMeterMicros(timing.Receive)}
}

func (m *Monitor) tokenProjectPage(epoch string, page []tokenMeterSourceRow, now int64) []TokenMeterObservation {
	facts := make([]TokenMeterObservation, 0, len(page))
	for _, r := range page {
		o := m.tokenMeterObservation(epoch, r, now)
		// Hash the original projection. The on-disk codec is not a revision.
		o.UsageJSON = packTokenUsage(o.UsageJSON)
		facts = append(facts, o)
	}
	return facts
}
