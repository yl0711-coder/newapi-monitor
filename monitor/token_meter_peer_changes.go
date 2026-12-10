package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// A control affects up to an hour of earlier and seven days of later
// observations. A persistent keyset scan keeps the tail of a busy cohort
// reachable without holding a SQLite transaction over the entire interval.
type tokenMeterCohort struct {
	User, Channel, Hour    int64
	Model, Group, Protocol string
}

func queueTokenMeterPeerChange(tx *gorm.DB, o TokenMeterObservation, now int64) error {
	if o.UserID <= 0 || o.ChannelID <= 0 || o.Model == "" {
		return nil
	}
	cohort := tokenMeterCohort{o.UserID, o.ChannelID, o.CreatedAt / 3600, o.Model, o.GroupName, o.Protocol}
	from, to := o.CreatedAt-3600, min(o.CreatedAt+7*86400, now)
	job := TokenMeterState{SourceEpoch: o.SourceEpoch, Task: "peer/" + tokenMeterProjectionJSON(cohort), WindowFrom: from, WindowTo: to, CursorAt: from - 1, Through: 1, LeaseGeneration: 1, LastSuccess: now}
	// Through counts changes. LeaseGeneration identifies the generation being
	// scanned. Finish an in-flight pass even when more controls arrive.
	return tx.Clauses(clause.OnConflict{Columns: []clause.Column{{Name: "source_epoch"}, {Name: "task"}}, DoUpdates: clause.Assignments(map[string]any{
		"window_from": gorm.Expr("MIN(window_from,excluded.window_from)"), "window_to": gorm.Expr("MAX(window_to,excluded.window_to)"), "through": gorm.Expr("through+1"),
	})}).Create(&job).Error
}

func (m *Monitor) advanceTokenMeterPeers(ctx context.Context, epoch string, now int64) error {
	return m.tokenMeterLocalWrite(ctx, func(tx *gorm.DB) error {
		var jobs []TokenMeterState
		if err := tx.Where("source_epoch=? AND task GLOB 'peer/*'", epoch).Order("last_success,task").Limit(4).Find(&jobs).Error; err != nil {
			return err
		}
		for _, j := range jobs {
			var c tokenMeterCohort
			if json.Unmarshal([]byte(strings.TrimPrefix(j.Task, "peer/")), &c) != nil {
				return errors.New("invalid token reference change scope")
			}
			var rows []struct{ LogID, CreatedAt int64 }
			if err := tx.Model(&TokenMeterObservation{}).Select("log_id,created_at").Where("source_epoch=? AND user_id=? AND model=? AND group_name=? AND protocol=? AND created_at BETWEEN ? AND ? AND (created_at,log_id)>(?,?) AND channel_id<>? AND checked_at>0 AND link_status='linked'",
				epoch, c.User, c.Model, c.Group, c.Protocol, j.WindowFrom, j.WindowTo, j.CursorAt, j.CursorID, c.Channel).Order("created_at,log_id").Limit(257).Find(&rows).Error; err != nil {
				return err
			}
			more := len(rows) > 256
			if more {
				rows = rows[:256]
			}
			if len(rows) > 0 {
				ids := make([]int64, len(rows))
				for i, r := range rows {
					ids[i] = r.LogID
				}
				if err := tx.Model(&TokenMeterObservation{}).Where("source_epoch=? AND log_id IN ? AND next_check_at NOT IN (1,2)", epoch, ids).Update("next_check_at", 1).Error; err != nil {
					return err
				}
			}
			q := tx.Model(&TokenMeterState{}).Where("source_epoch=? AND task=?", epoch, j.Task)
			switch {
			case more:
				tail := rows[len(rows)-1]
				if err := q.Updates(map[string]any{"cursor_at": tail.CreatedAt, "cursor_id": tail.LogID, "last_success": now}).Error; err != nil {
					return err
				}
			case j.Through != j.LeaseGeneration:
				if err := q.Updates(map[string]any{"cursor_at": j.WindowFrom - 1, "cursor_id": 0, "lease_generation": j.Through, "last_success": now}).Error; err != nil {
					return err
				}
			default:
				if err := q.Delete(&TokenMeterState{}).Error; err != nil {
					return err
				}
			}
		}
		return nil
	})
}
