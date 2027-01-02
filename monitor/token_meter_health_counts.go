package monitor

import (
	"strings"

	"gorm.io/gorm"
)

// Count every retained observation, including those hidden by a finding in
// the report projection. Keep exact due seconds, so polling never rounds the
// current second or needs to reclassify historical rows as the clock moves.
func tokenHealthKey(row string) string {
	first := strings.ReplaceAll(tokenMeterUnassessedObservationSQL, "o.", row+".")
	due := "CASE WHEN COALESCE(" + row + ".checked_at,0)=0 THEN 1 ELSE COALESCE(" + row + ".next_check_at,0) END"
	return "COALESCE(" + row + ".source_epoch,''),COALESCE(" + row + ".link_status,'')," + due + ",COALESCE(" + row + ".next_check_at BETWEEN 1 AND 9223372036854775806,0)," + first
}

// The caller holds the main-store migration transaction. Rebuild only on
// first install or after an incomplete trigger set. A failed write rolls
// back the facts, cursor and counters together.
func migrateTokenHealthCounts(tx *gorm.DB) error {
	const table = "token_meter_health_counts"
	const keys = "source_epoch,link_status,due,active,first_due"
	const cols = "source_epoch,link_status,next_check_at,checked_at,first_checked_at,check_hash"
	const upsert = " ON CONFLICT(" + keys + ") DO UPDATE SET n=n+excluded.n"
	oldKey, newKey := tokenHealthKey("OLD"), tokenHealthKey("NEW")
	plus := "INSERT INTO " + table + " VALUES(" + newKey + ",1)" + upsert + ";"
	match := " WHERE (" + keys + ")=(" + oldKey + ")"
	minus := "UPDATE " + table + " SET n=n-1" + match + "; SELECT CASE WHEN changes()<>1 THEN RAISE(ABORT,'missing token health count') END; DELETE FROM " + table + match + " AND n=0;"
	const source = " ON token_meter_observations "
	const trigger = "CREATE TRIGGER IF NOT EXISTS tm_health_"
	statements := []string{
		trigger + "insert AFTER INSERT" + source + "BEGIN " + plus + " END",
		trigger + "delete AFTER DELETE" + source + "BEGIN " + minus + " END",
		trigger + "update AFTER UPDATE OF " + cols + source + "WHEN (" + oldKey + ") IS NOT (" + newKey + ") BEGIN " + minus + plus + " END",
	}
	var installed int
	if err := tx.Raw("SELECT COUNT(*) FROM sqlite_schema WHERE (type='table' AND name=?) OR (type='trigger' AND tbl_name='token_meter_observations' AND name IN ('tm_health_insert','tm_health_delete','tm_health_update'))", table).Scan(&installed).Error; err != nil {
		return err
	}
	if installed == 1+len(statements) {
		return nil
	}
	if err := tx.Exec("CREATE TABLE IF NOT EXISTS " + table + " (source_epoch TEXT NOT NULL, link_status TEXT NOT NULL, due INTEGER NOT NULL, active INTEGER NOT NULL, first_due INTEGER NOT NULL, n INTEGER NOT NULL CHECK(n>=0), PRIMARY KEY(" + keys + ")) WITHOUT ROWID").Error; err != nil {
		return err
	}
	if err := tx.Exec("DELETE FROM " + table).Error; err != nil {
		return err
	}
	// Stream the old rows into the keyed table instead of sorting all of
	// them in temp_store=MEMORY during a resource-constrained upgrade.
	if err := tx.Exec("INSERT INTO " + table + " SELECT " + tokenHealthKey("o") + ",1 FROM token_meter_observations o WHERE 1" + upsert).Error; err != nil {
		return err
	}
	for _, sql := range statements {
		if err := tx.Exec(sql).Error; err != nil {
			return err
		}
	}
	return nil
}

const tokenHealthLinksSQL = "SELECT link_status,sum(n) AS n,sum(n*active) AS active,sum(n*first_due) AS first_due FROM token_meter_health_counts WHERE source_epoch=? GROUP BY link_status"

// Corrections with a current finding belong to reassessment even if a
// reinserted row has lost its first-check columns. Read one snapshot.
const tokenHealthQueueSQL = `WITH totals AS (
 SELECT COALESCE(SUM(n) FILTER(WHERE due BETWEEN 1 AND ?),0) AS pending,COALESCE(SUM(n*first_due),0) AS initial
 FROM token_meter_health_counts WHERE source_epoch=?
), corrected AS (
 SELECT COUNT(*) AS n FROM token_meter_findings f CROSS JOIN token_meter_observations o
 WHERE f.source_epoch=? AND f.current=1 AND o.source_epoch=f.source_epoch AND o.log_id=f.log_id AND ` + tokenMeterUnassessedObservationSQL + `
) SELECT initial-n AS unassessed,pending-initial+n AS recheck FROM totals CROSS JOIN corrected`
