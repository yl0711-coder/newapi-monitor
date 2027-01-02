package monitor

import (
	"fmt"
	"strings"

	"gorm.io/gorm"
)

const tokenMeterCountBucket = 300
const tokenMeterCountTable = "token_meter_observation_counts"
const tokenMeterCountKeys = "source_epoch,bucket,scope,raw_rules,checked,recheck_at"

// Keep SQLite's NULL/open-value distinctions for dimension filters. Only
// rows with identical status, rule, dimension and recheck bucket can share
// one contribution. The active recheck bucket is read at second precision.
func tokenMeterCountKey(row string) string {
	scope := []string{"user_id", "channel_id", "group_name", "model", "subject", "unit", "quota_per_unit"}
	for i, field := range scope {
		scope[i] = row + "." + field
	}
	checked := "NOT " + strings.ReplaceAll(tokenMeterUnassessedObservationSQL, "o.", row+".")
	due := strings.ReplaceAll(tokenMeterRecheckAtSQL, "o.", row+".")
	recheck := fmt.Sprintf("CASE WHEN (%[1]s)<%[2]d THEN (%[1]s) ELSE (%[1]s)/%[2]d*%[2]d END", due, tokenMeterCountBucket)
	return fmt.Sprintf("%[1]s.source_epoch,%[1]s.created_at/%[2]d*%[2]d,json_array(%[3]s),COALESCE(%[1]s.assessment_json,''),%[4]s,%[5]s", row, tokenMeterCountBucket, strings.Join(scope, ","), checked, recheck)
}

func tokenMeterCountVisible(row string) string {
	return row + ".source_epoch IS NOT NULL AND " + row + ".created_at>0 AND NOT EXISTS (SELECT 1 FROM token_meter_findings f WHERE f.source_epoch=" + row + ".source_epoch AND f.log_id=" + row + ".log_id AND f.current=1)"
}

func migrateTokenMeterCounts(tx *gorm.DB) error {
	const table = tokenMeterCountTable
	if err := tx.Exec("CREATE TABLE IF NOT EXISTS " + table + " (source_epoch TEXT NOT NULL,bucket INTEGER NOT NULL,scope TEXT NOT NULL,raw_rules TEXT NOT NULL,checked INTEGER NOT NULL,recheck_at INTEGER NOT NULL,n INTEGER NOT NULL CHECK(n>=0),generation INTEGER NOT NULL,PRIMARY KEY(" + tokenMeterCountKeys + ")) WITHOUT ROWID").Error; err != nil {
		return err
	}
	trigger := func(name, action, target, when, body string) string {
		return "CREATE TRIGGER IF NOT EXISTS tm_report_count_" + name + " AFTER " + action + " ON " + target + " WHEN " + when + " BEGIN " + body + "; END"
	}
	const obs = "token_meter_observations"
	const finding = "token_meter_findings"
	add := func(key, generation, fromWhere string) string {
		return "INSERT INTO " + table + " SELECT " + key + ",1," + generation + fromWhere + " ON CONFLICT(" + tokenMeterCountKeys + ") DO UPDATE SET n=n+1,generation=MAX(generation,excluded.generation)"
	}
	oldKey, newKey, dbKey := tokenMeterCountKey("OLD"), tokenMeterCountKey("NEW"), tokenMeterCountKey("o")
	groupKey := table + "." + strings.ReplaceAll(tokenMeterCountKeys, ",", ","+table+".")
	// When the newest matching row leaves, its generation may no longer
	// belong to this group. Only that group, within one indexed bucket,
	// needs a maximum recomputation. Pre-migration groups have generation 0.
	remainingMax := fmt.Sprintf("(SELECT COALESCE(MAX(o.report_generation),0) FROM %s o WHERE o.source_epoch=%s.source_epoch AND o.created_at>=%s.bucket AND o.created_at<%s.bucket+%d AND (%s)=(%s) AND %s)", obs, table, table, table, tokenMeterCountBucket, dbKey, groupKey, tokenMeterCountVisible("o"))
	// Each removal has exactly one OLD key or at most one observation
	// identified by its (epoch, log ID) primary key. A tuple IN subquery
	// can scan every report bucket for each deleted or updated observation.
	remove := func(key, generation, fromWhere string) string {
		match := "(" + tokenMeterCountKeys + ")=(SELECT " + key + fromWhere + ")"
		return "UPDATE " + table + " SET n=n-1,generation=CASE WHEN n>1 AND generation>0 AND generation=" + generation + " THEN " + remainingMax + " ELSE generation END WHERE " + match
	}
	oldVisible, newVisible := tokenMeterCountVisible("OLD"), tokenMeterCountVisible("NEW")
	// The separate report-generation trigger can execute before or after
	// this trigger. Read the stored generation on insert; its own UPDATE
	// also advances the active group's generation.
	newGeneration := "(SELECT report_generation FROM " + obs + " WHERE rowid=NEW.rowid)"
	oldObservation := " FROM " + obs + " o WHERE o.source_epoch=OLD.source_epoch AND o.log_id=OLD.log_id AND o.created_at>0"
	newObservation := " FROM " + obs + " o WHERE o.source_epoch=NEW.source_epoch AND o.log_id=NEW.log_id AND o.created_at>0"
	hiddenGeneration := "(SELECT o.report_generation" + newObservation + ")"
	moved := "(OLD.source_epoch IS NOT NEW.source_epoch OR OLD.log_id IS NOT NEW.log_id)"
	cols := "source_epoch,log_id,created_at,user_id,channel_id,group_name,model,subject,unit,quota_per_unit,assessment_json,first_checked_at,checked_at,check_hash,next_check_at"
	stmts := []string{
		trigger("empty", "UPDATE OF n", table, "NEW.n=0", "DELETE FROM "+table+" WHERE ("+tokenMeterCountKeys+")=(NEW."+strings.ReplaceAll(tokenMeterCountKeys, ",", ",NEW.")+")"),
		trigger("obs_insert", "INSERT", obs, newVisible, add(newKey, newGeneration, " WHERE 1")),
		trigger("obs_delete", "DELETE", obs, oldVisible, remove(oldKey, "OLD.report_generation", "")),
		trigger("obs_update", "UPDATE OF "+cols, obs, "("+oldKey+") IS NOT ("+newKey+") OR "+moved+" OR (COALESCE(OLD.created_at,0)>0)<>(COALESCE(NEW.created_at,0)>0)", remove(oldKey, "OLD.report_generation", " WHERE "+oldVisible)+"; "+add(newKey, newGeneration, " WHERE "+newVisible)),
		trigger("obs_generation", "UPDATE OF report_generation", obs, "NEW.report_generation>OLD.report_generation AND "+newVisible, "UPDATE "+table+" SET generation=MAX(generation,NEW.report_generation) WHERE ("+tokenMeterCountKeys+")=("+newKey+")"),
		trigger("hide", "INSERT", finding, "NEW.current=1", remove(dbKey, hiddenGeneration, newObservation)),
		trigger("uncover", "DELETE", finding, "OLD.current=1", add(dbKey, "o.report_generation", oldObservation)),
		trigger("enter", "UPDATE OF current,source_epoch,log_id", finding, "NEW.current=1 AND (OLD.current IS NOT 1 OR "+moved+")", remove(dbKey, hiddenGeneration, newObservation)),
		trigger("leave", "UPDATE OF current,source_epoch,log_id", finding, "OLD.current=1 AND (NEW.current IS NOT 1 OR "+moved+")", add(dbKey, "o.report_generation", oldObservation)),
	}
	var installed int
	if err := tx.Raw("SELECT count(*) FROM sqlite_schema WHERE type='trigger' AND name GLOB 'tm_report_count_*'").Scan(&installed).Error; err != nil {
		return err
	}
	if installed != len(stmts) {
		// First migration (or a restored pre-rollup schema). Reconstruct only
		// from retained local facts in the same migration transaction.
		if err := tx.Exec("DELETE FROM " + table).Error; err != nil {
			return err
		}
		if err := tx.Exec("INSERT INTO " + table + " SELECT " + dbKey + ",COUNT(*),MAX(o.report_generation) FROM " + obs + " o WHERE " + tokenMeterCountVisible("o") + " GROUP BY 1,2,3,4,5,6").Error; err != nil {
			return err
		}
	}
	// Replace only legacy removals in the existing migration transaction.
	// Their contributions are still valid. Count them before dropping any
	// triggers so an upgrade never forces a full rollup reconstruction.
	var legacy []string
	if err := tx.Raw("SELECT name FROM sqlite_schema WHERE type='trigger' AND name IN ('tm_report_count_obs_delete','tm_report_count_obs_update','tm_report_count_hide','tm_report_count_enter') AND instr(sql,?)>0", "("+tokenMeterCountKeys+") IN (SELECT ").Scan(&legacy).Error; err != nil {
		return err
	}
	for _, name := range legacy {
		if err := tx.Exec("DROP TRIGGER " + name).Error; err != nil {
			return err
		}
	}
	for _, stmt := range stmts {
		if err := tx.Exec(stmt).Error; err != nil {
			return err
		}
	}
	return nil
}

// The rows at each edge still use their exact event timestamps. Findings
// retain their full rule, method and evidence fields for money drilldowns.
func tokenMeterCountPopulation(q tokenMeterFilter, now int64) (string, []any) {
	one := func(sql string) string { return "SELECT p.*,1 AS weight FROM (" + sql + ") p" }
	branches := []string{one(tokenMeterFindingRowsSQL)}
	args := []any{q.SourceEpoch, q.From, q.To}
	if q.findingsOnly() {
		return branches[0], args // These filters can match only a published finding.
	}
	raw := func(lo, hi int64) {
		if lo < hi {
			branches = append(branches, one(tokenMeterObservationRowsSQL))
			args = append(args, q.SourceEpoch, lo, hi)
		}
	}
	if q.To-q.From < tokenMeterCountBucket {
		raw(q.From, q.To)
		return strings.Join(branches, " UNION ALL "), args
	}
	start, end := q.From/tokenMeterCountBucket*tokenMeterCountBucket, q.To/tokenMeterCountBucket*tokenMeterCountBucket
	if start < q.From {
		start += tokenMeterCountBucket
	}
	if start >= end {
		raw(q.From, q.To)
	} else {
		raw(q.From, start)
		groupSQL := `SELECT 0 AS log_id,bucket AS occurred_at,0 AS revision,0 AS published_at,scope->>0 AS user_id,scope->>1 AS channel_id,
 scope->>3 AS model,scope->>2 AS group_name,'' AS supplier,'' AS event_key,0 AS risk,'' AS result_hash,raw_rules,'' AS evidence_grade,
 NULL AS actual_quota,NULL AS formula_delta,NULL AS estimate_low,NULL AS estimate_high,scope->>4 AS subject,scope->>5 AS unit,
 CAST(scope->>6 AS INTEGER) AS quota_per_unit,'' AS loss_reason,checked,recheck_at,'' AS loss_method,generation,n AS weight
 FROM ` + tokenMeterCountTable + " WHERE source_epoch=? AND bucket>=? AND bucket<?"
		args = append(args, q.SourceEpoch, start, end)
		dueStart := now / tokenMeterCountBucket * tokenMeterCountBucket
		if dueStart >= tokenMeterCountBucket && now%tokenMeterCountBucket != tokenMeterCountBucket-1 {
			// A recheck timestamp within the current bucket can fall on either
			// side of "now". Retrieve just these observations from the due index.
			// The sentinel for a completed assessment remains in its remote bucket.
			groupSQL += " AND recheck_at<>?"
			args = append(args, dueStart)
			branches = append(branches, groupSQL)
			dueRows := strings.Replace(tokenMeterObservationRowsSQL, "FROM token_meter_observations o WHERE", "FROM token_meter_observations o INDEXED BY idx_tm_epoch_due_order WHERE", 1)
			branches = append(branches, one(dueRows+" AND o.checked_at>0 AND o.next_check_at>=? AND o.next_check_at<?"))
			args = append(args, q.SourceEpoch, start, end, dueStart, dueStart+tokenMeterCountBucket)
		} else {
			branches = append(branches, groupSQL)
		}
		raw(end, q.To)
	}
	return strings.Join(branches, " UNION ALL "), args
}
