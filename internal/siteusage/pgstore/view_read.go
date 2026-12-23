package pgstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"strings"
	"time"
)

func revisionFromStatus(name string) string {
	if !strings.HasPrefix(name, "hk_scope_status_e") {
		return ""
	}
	return strings.Replace(name, "hk_scope_status_", "hk_view_revisions_", 1)
}
func revisionFunction(s su.Scope) string { return revisionFromStatus(statusFunction(s)) }
func installViewRevisions(ctx context.Context, tx *sql.Tx, s AccessSpec) error {
	fn := "site_usage." + quoteAccessIdentifier(revisionFunction(s.Scope)) + "(text,bigint,integer,jsonb)"
	ddl := fmt.Sprintf(`CREATE OR REPLACE FUNCTION site_usage.%s(p_site text,p_epoch bigint,p_reader integer,p_manifest jsonb)
 RETURNS TABLE(site_id text,source_epoch bigint,control_rev bigint,visibility_rev bigint,directory_revoke_rev bigint,revoke_rev bigint,recovery_rev bigint,blocked_reason text)
 LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog SET row_security=on AS $view$
 BEGIN
 IF p_site IS DISTINCT FROM 'aliyun-hk' OR p_epoch IS DISTINCT FROM %d::bigint THEN
 RAISE EXCEPTION 'site usage scope denied' USING ERRCODE='42501'; END IF;
 %s
 RETURN QUERY SELECT v.site_id,v.source_epoch,v.control_rev,v.visibility_rev,v.directory_revoke_rev,v.revoke_rev,v.recovery_rev,v.blocked_reason
 FROM site_usage.view_state v JOIN site_usage.origins o USING(site_id,source_epoch) JOIN site_usage.sites s USING(site_id)
 WHERE v.site_id=p_site AND v.source_epoch=p_epoch AND s.enabled AND o.state='active';
 END $view$;
 REVOKE ALL ON FUNCTION %s FROM PUBLIC;
 ALTER FUNCTION %s OWNER TO %s;`,
		quoteAccessIdentifier(revisionFunction(s.Scope)), s.Scope.SourceEpoch, readerSchemaAssertion, fn, fn, quoteAccessIdentifier(s.ReaderOwner))
	if _, e := tx.ExecContext(ctx, ddl); e != nil {
		return e
	}
	for _, r := range []string{s.Report, s.Directory, s.Ops} {
		if _, e := tx.ExecContext(ctx, "GRANT EXECUTE ON FUNCTION "+fn+" TO "+quoteAccessIdentifier(r)); e != nil {
			return e
		}
	}
	return nil
}

// ReadViewRevision uses only a fixed, scoped, version-handshaken read function.
// Callers still must authorize the person before/after a buffered report. This
// component neither returns business data nor makes PG a main-site dependency.
func ReadViewRevision(ctx context.Context, db *sql.DB, scope su.Scope) (ViewRevision, error) {
	var zero ViewRevision
	if db == nil || scope.Validate() != nil || scope.SiteID != su.HongKongSite {
		return zero, ErrAccessSpec
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	tx, e := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if e != nil {
		return zero, e
	}
	defer func() { _ = tx.Rollback() }()
	steps, e := loadMigrations(migrationFiles)
	if e != nil {
		return zero, e
	}
	var v ViewRevision
	var blocked sql.NullString
	e = tx.QueryRowContext(ctx, "SELECT * FROM site_usage."+quoteAccessIdentifier(revisionFunction(scope))+"($1,$2,$3,$4::jsonb)", scope.SiteID, scope.SourceEpoch, len(steps), readerManifest(steps)).Scan(&v.Scope.SiteID, &v.Scope.SourceEpoch, &v.Control, &v.Visibility, &v.Directory, &v.Global, &v.Recovery, &blocked)
	if errors.Is(e, sql.ErrNoRows) {
		return zero, ErrVersionReference
	}
	if e != nil {
		return zero, e
	}
	v.BlockedReason = blocked.String
	if v.Scope != scope || !v.valid() {
		return zero, ErrVersionReference
	}
	if e = tx.Commit(); e != nil {
		return zero, e
	}
	return v, nil
}
