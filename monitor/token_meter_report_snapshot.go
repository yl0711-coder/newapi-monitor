package monitor

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	"gorm.io/gorm"
)

// The clock is shared by the two report projections. A newly visible or
// revised row always receives a generation greater than every older match.
// Removing matches lowers their count; replacing them raises their maximum.
// Both operations commit with the data, including writes outside the sampler.
func migrateTokenMeterReport(tx *gorm.DB) error {
	for _, stmt := range []string{
		"CREATE INDEX IF NOT EXISTS idx_tm_report_obs ON token_meter_observations(source_epoch,created_at,log_id)",
		"CREATE INDEX IF NOT EXISTS idx_tm_report_finding ON token_meter_findings(source_epoch,occurred_at,log_id) WHERE current=1",
		"CREATE TABLE IF NOT EXISTS token_meter_report_clock (id INTEGER PRIMARY KEY CHECK(id=1), seed BLOB NOT NULL, generation INTEGER NOT NULL)",
		"INSERT OR IGNORE INTO token_meter_report_clock VALUES (1,randomblob(16),0)",
	} {
		if err := tx.Exec(stmt).Error; err != nil {
			return err
		}
	}
	const advance = "UPDATE token_meter_report_clock SET generation=generation+1 WHERE id=1; "
	const generation = "(SELECT generation FROM token_meter_report_clock WHERE id=1)"
	for _, table := range []struct{ name, fields string }{
		{"observations", "source_epoch log_id created_at user_id channel_id group_name model supplier subject unit quota quota_per_unit input_hash check_hash assessment_json"},
		{"findings", "source_epoch log_id occurred_at user_id channel_id group_name model supplier subject unit quota_per_unit current revision result_hash rules_json risk actual_quota formula_delta estimate_low estimate_high rule_version evidence_grade event_key"},
	} {
		name := "token_meter_" + table.name
		trigger := func(suffix, action, when, body string) error {
			return tx.Exec("CREATE TRIGGER IF NOT EXISTS tm_report_" + table.name + "_" + suffix + " AFTER " + action + " ON " + name + " WHEN " + when + " BEGIN " + advance + body + " END").Error
		}
		active := "1"
		if table.name == "findings" {
			active = "NEW.current=1"
		}
		touch := "UPDATE " + name + " SET report_generation=" + generation + " WHERE rowid=NEW.rowid;"
		if err := trigger("insert", "INSERT", active, touch); err != nil {
			return err
		}
		var changed []string
		for _, field := range strings.Fields(table.fields) {
			changed = append(changed, "OLD."+field+" IS NOT NEW."+field)
		}
		if table.name == "observations" {
			changed = append(changed, "("+strings.ReplaceAll(tokenMeterUnassessedObservationSQL, "o.", "OLD.")+") <> ("+strings.ReplaceAll(tokenMeterUnassessedObservationSQL, "o.", "NEW.")+")")
		}
		if err := trigger("update", "UPDATE", active+" AND ("+strings.Join(changed, " OR ")+")", touch); err != nil {
			return err
		}
		if table.name == "findings" {
			// A correction can give the observation and its shadowing finding
			// different timestamps. Stamp the uncovered observation itself.
			uncover := "UPDATE token_meter_observations SET report_generation=" + generation + " WHERE source_epoch=OLD.source_epoch AND log_id=OLD.log_id;"
			if err := trigger("delete", "DELETE", "OLD.current=1", uncover); err != nil {
				return err
			}
			if err := trigger("leave", "UPDATE", "OLD.current=1 AND (NEW.current IS NOT 1 OR OLD.source_epoch IS NOT NEW.source_epoch OR OLD.log_id IS NOT NEW.log_id)", uncover); err != nil {
				return err
			}
		} else {
			// A retained finding also reports whether its observation still
			// exists. Losing it is visible even if a newer sibling is on the page.
			match := "source_epoch=OLD.source_epoch AND log_id=OLD.log_id AND current=1"
			exists := "EXISTS (SELECT 1 FROM token_meter_findings WHERE " + match + ")"
			detach := "UPDATE token_meter_findings SET report_generation=" + generation + " WHERE " + match + ";"
			if err := trigger("delete", "DELETE", exists, detach); err != nil {
				return err
			}
			if err := trigger("leave", "UPDATE", "(OLD.source_epoch IS NOT NEW.source_epoch OR OLD.log_id IS NOT NEW.log_id) AND "+exists, detach); err != nil {
				return err
			}
		}
	}
	return nil
}

func tokenMeterReportSnapshot(tx *gorm.DB, q tokenMeterFilter, count int, generation int64) (string, error) {
	var clock struct{ Seed []byte }
	if err := tx.Raw("SELECT seed FROM token_meter_report_clock WHERE id=1").Take(&clock).Error; err != nil {
		return "", err
	}
	// Remapping a notice can select existing findings without revising any
	// row. Its indirect members come from one channel/model or one log ID.
	// Different channel/model sets are disjoint; a singleton can coincide
	// with a filtered group. Count and first ID distinguish those cases.
	var indirect struct{ N, FirstID int64 }
	if q.Event != "" && count > 0 {
		sql, args := tokenMeterSQL(q, nil, tokenMeterFindingRowsSQL)
		if err := tx.Raw("SELECT COUNT(*) AS n, COALESCE(MIN(log_id),0) AS first_id FROM ("+sql+") WHERE event_key IS NOT ?", append(args, q.Event)...).Scan(&indirect).Error; err != nil {
			return "", err
		}
	}
	q.Snapshot, q.AfterAt, q.AfterID, q.Limit, q.FollowSeconds = "", 0, "", 0, 0
	filter, err := json.Marshal(q)
	if err != nil {
		return "", err
	}
	h := sha256.New()
	fmt.Fprintf(h, "%x %s %d %d %d %d", clock.Seed, filter, count, generation, indirect.N, indirect.FirstID)
	return hex.EncodeToString(h.Sum(nil)), nil
}
