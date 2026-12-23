package pgstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

// ScopeStatus contains no user names, account IDs, source references, payloads,
// cursors, holders, keys, balances or business completeness assertions.
type ScopeStatus struct {
	Scope         siteusage.Scope
	Enabled       bool
	SourceState   string
	SchemaVersion int
}

// ReadScopeStatus uses only the fixed scoped function, never raw table reads or
// another domain's DSN. This is an internal primitive, not the H06 report API or
// a substitute for per-person authorization/revocation before and after reads.
func ReadScopeStatus(ctx context.Context, db *sql.DB, scope siteusage.Scope) (ScopeStatus, error) {
	if db == nil || scope.Validate() != nil || scope.SiteID != siteusage.HongKongSite {
		return ScopeStatus{}, ErrAccessSpec
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return ScopeStatus{}, err
	}
	defer func() { _ = tx.Rollback() }()
	steps, err := loadMigrations(migrationFiles)
	if err != nil {
		return ScopeStatus{}, err
	}
	manifest := readerManifest(steps)
	var result ScopeStatus
	err = tx.QueryRowContext(ctx, `SELECT site_id,source_epoch,enabled,source_state,schema_version FROM site_usage.`+
		quoteAccessIdentifier(statusFunction(scope))+`($1,$2,$3,$4::jsonb)`, scope.SiteID, scope.SourceEpoch, len(steps), manifest).
		Scan(&result.Scope.SiteID, &result.Scope.SourceEpoch, &result.Enabled, &result.SourceState, &result.SchemaVersion)
	if err != nil {
		return ScopeStatus{}, err
	}
	if result.Scope != scope {
		return ScopeStatus{}, errors.New("site usage status scope mismatch")
	}
	if err := tx.Commit(); err != nil {
		return ScopeStatus{}, err
	}
	return result, nil
}

func readerManifest(steps []migration) string {
	type entry struct {
		Version  int    `json:"version"`
		Name     string `json:"name"`
		Checksum string `json:"checksum"`
	}
	entries := make([]entry, 0, len(steps))
	for _, s := range steps {
		entries = append(entries, entry{s.Version, s.Name, fmt.Sprintf("%x", s.Digest)})
	}
	b, _ := json.Marshal(entries)
	return string(b)
}
