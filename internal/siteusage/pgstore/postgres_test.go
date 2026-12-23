//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	_ "github.com/jackc/pgx/v5/stdlib"
)

func syntheticDB(t *testing.T) *sql.DB {
	t.Helper()
	u, err := url.Parse(os.Getenv("SITE_USAGE_TEST_DSN"))
	if err != nil || u == nil || u.User == nil {
		t.Fatal("invalid synthetic test target")
	}
	pw, _ := u.User.Password()
	if os.Getenv("SITE_USAGE_PG_TEST_CONFIRM") != "LOCAL_SYNTHETIC_ONLY" ||
		u.Scheme != "postgres" || u.Host != "127.0.0.1:5432" || u.Path != "/p02" ||
		u.User.Username() != "p02" || pw != "p02-local-synthetic" || u.RawQuery != "sslmode=disable" {
		t.Fatal("refuse non-synthetic target")
	}
	db, err := sql.Open("pgx", u.String())
	if err != nil {
		t.Fatal("open synthetic target")
	}
	db.SetMaxOpenConns(2)
	db.SetMaxIdleConns(2)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func execSQL(t *testing.T, db *sql.DB, q string, args ...any) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := db.ExecContext(ctx, q, args...); err != nil {
		t.Fatal(err)
	}
}

func rejectSQL(t *testing.T, db *sql.DB, q, code string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err := db.ExecContext(ctx, q)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != code {
		t.Fatalf("wanted %s, got %v", code, err)
	}
}

func TestPGMigrationAtomicityCompatibilityAndLock(t *testing.T) {
	db := syntheticDB(t)
	ctx := context.Background()
	execSQL(t, db, `DROP SCHEMA IF EXISTS site_usage CASCADE`)
	defer execSQL(t, db, `DROP SCHEMA IF EXISTS site_usage CASCADE`)
	broken := fstest.MapFS{"migrations/0001_bad.sql": {Data: []byte(`CREATE TABLE site_usage.half_done(id bigint); SELECT 1/0;`)}}
	if _, err := migrate(ctx, db, broken); err == nil {
		t.Fatal("broken migration succeeded")
	}
	var absent bool
	if err := db.QueryRow(`SELECT pg_catalog.to_regnamespace('site_usage') IS NULL`).Scan(&absent); err != nil || !absent {
		t.Fatal("failed migration left partial schema", err)
	}
	n, err := Migrate(ctx, db)
	steps, _ := loadMigrations(migrationFiles)
	if err != nil || n != len(steps) {
		t.Fatal(n, err)
	}
	n, err = Migrate(ctx, db)
	if err != nil || n != 0 {
		t.Fatal("repeat migration changed schema", n, err)
	}
	if err := CheckCompatibility(ctx, db); err != nil {
		t.Fatal(err)
	}
	execSQL(t, db, `UPDATE site_usage.schema_migrations SET checksum=decode(repeat('00',32),'hex') WHERE version=1`)
	if err := CheckCompatibility(ctx, db); !errors.Is(err, ErrChecksum) {
		t.Fatal(err)
	}
	if _, err := Migrate(ctx, db); !errors.Is(err, ErrChecksum) {
		t.Fatal(err)
	}
	execSQL(t, db, `UPDATE site_usage.schema_migrations SET checksum=$1 WHERE version=1`, steps[0].Digest[:])
	future := len(steps) + 1
	execSQL(t, db, `INSERT INTO site_usage.schema_migrations(version,name,checksum,min_reader) VALUES($1,'future',decode(repeat('11',32),'hex'),$1)`, future)
	if err := CheckCompatibility(ctx, db); !errors.Is(err, ErrVersion) {
		t.Fatal(err)
	}
	if _, err := Migrate(ctx, db); !errors.Is(err, ErrVersion) {
		t.Fatal(err)
	}
	execSQL(t, db, `UPDATE site_usage.schema_migrations SET min_reader=1 WHERE version=$1`, future)
	if err := CheckCompatibility(ctx, db); err != nil {
		t.Fatal("declared compatible expansion rejected", err)
	}
	if err := CheckWriterCompatibility(ctx, db); !errors.Is(err, ErrVersion) {
		t.Fatal("old writer accepted expanded schema", err)
	}
	if _, err := Migrate(ctx, db); !errors.Is(err, ErrVersion) {
		t.Fatal("old migrator accepted unknown future step", err)
	}
	execSQL(t, db, `DELETE FROM site_usage.schema_migrations WHERE version=$1`, future)
	lock, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lock.Rollback() }()
	if _, err := lock.Exec(`SELECT pg_catalog.pg_advisory_xact_lock($1)`, MigrationLock); err != nil {
		t.Fatal(err)
	}
	if _, err := Migrate(ctx, db); !errors.Is(err, ErrMigrationBusy) {
		t.Fatal(err)
	}
	if err := lock.Rollback(); err != nil {
		t.Fatal(err)
	}
	if _, err := Migrate(ctx, db); err != nil {
		t.Fatal("lock not released", err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := Migrate(canceled, db); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestPGRejectsUnmanagedPrototype(t *testing.T) {
	db := syntheticDB(t)
	execSQL(t, db, `CREATE SCHEMA site_usage; CREATE TABLE site_usage.accounts(user_id bigint PRIMARY KEY); INSERT INTO site_usage.accounts VALUES(7)`)
	defer execSQL(t, db, `DROP SCHEMA site_usage CASCADE`)
	if _, err := Migrate(context.Background(), db); !errors.Is(err, ErrUnmanaged) {
		t.Fatal(err)
	}
	var id int
	if err := db.QueryRow(`SELECT user_id FROM site_usage.accounts`).Scan(&id); err != nil || id != 7 {
		t.Fatal("prototype changed", err)
	}
}

func TestPGFailedExpansionPreservesPreviouslyCommittedData(t *testing.T) {
	db := syntheticDB(t)
	if _, err := Migrate(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	defer execSQL(t, db, `DROP SCHEMA site_usage CASCADE`)
	execSQL(t, db, `INSERT INTO site_usage.sites VALUES('main','Main','kept.test',false)`)
	current, err := loadMigrations(migrationFiles)
	if err != nil {
		t.Fatal(err)
	}
	steps := fstest.MapFS{}
	for _, step := range current {
		steps[step.Name] = &fstest.MapFile{Data: []byte(step.SQL)}
	}
	steps[fmt.Sprintf("migrations/%04d_broken.sql", len(current)+1)] = &fstest.MapFile{Data: []byte(`UPDATE site_usage.sites SET domain='changed.test'; CREATE TABLE site_usage.half_done(id bigint); SELECT 1/0;`)}
	if _, err := migrate(context.Background(), db, steps); err == nil {
		t.Fatal("broken expansion succeeded")
	}
	var domain string
	var count int
	if err := db.QueryRow(`SELECT domain FROM site_usage.sites`).Scan(&domain); err != nil || domain != "kept.test" {
		t.Fatal("existing data changed", err)
	}
	if err := db.QueryRow(`SELECT count(*) FROM site_usage.schema_migrations`).Scan(&count); err != nil || count != len(current) {
		t.Fatal("failed receipt survived", err)
	}
	if err := CheckCompatibility(context.Background(), db); err != nil {
		t.Fatal("old schema no longer usable", err)
	}
}

func TestPGSiteOriginAndAccountConstraints(t *testing.T) {
	db := syntheticDB(t)
	if _, err := Migrate(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	defer execSQL(t, db, `DROP SCHEMA site_usage CASCADE`)
	execSQL(t, db, `INSERT INTO site_usage.sites VALUES('main','Main','main.test',false),('aliyun-hk','HK','hk.test',false);
 INSERT INTO site_usage.origins(site_id,source_epoch,source_ref,state,approval_ref) VALUES
 ('main',1,'main-source','active','synthetic'),('aliyun-hk',1,'hk-source','active','synthetic'),('aliyun-hk',2,'hk-source','preparing','synthetic');
 INSERT INTO site_usage.accounts(site_id,source_epoch,user_id,identity_kind) VALUES
 ('main',1,7,'source'),('aliyun-hk',1,7,'source'),('aliyun-hk',2,7,'source'),('aliyun-hk',1,0,'unknown'),('aliyun-hk',1,9223372036854775807,'source')`)
	for _, tc := range []struct{ sql, code string }{
		{`INSERT INTO site_usage.sites VALUES('other','x','x.test',false)`, "23514"},
		{`INSERT INTO site_usage.accounts VALUES('main',2,7,'source',now())`, "23503"},
		{`INSERT INTO site_usage.accounts VALUES('aliyun-hk',1,0,'source',now())`, "23514"},
		{`INSERT INTO site_usage.accounts VALUES('aliyun-hk',1,-1,'source',now())`, "23514"},
		{`UPDATE site_usage.origins SET state='active' WHERE site_id='aliyun-hk' AND source_epoch=2`, "23505"},
		{`UPDATE site_usage.origins SET source_ref='reassigned' WHERE site_id='aliyun-hk' AND source_epoch=2`, "23514"},
		{`DELETE FROM site_usage.origins WHERE site_id='aliyun-hk' AND source_epoch=2`, "23514"},
	} {
		t.Run(tc.code+tc.sql[:6], func(t *testing.T) { rejectSQL(t, db, tc.sql, tc.code) })
	}
	execSQL(t, db, `INSERT INTO site_usage.bindings VALUES('aliyun-hk',1,'hk','usage','producer',decode(repeat('01',32),'hex'),'project','usage','bucket','site-usage/1/',1,'active');
 INSERT INTO site_usage.binding_shards VALUES('aliyun-hk',1,'hk',0)`)
	rejectSQL(t, db, `INSERT INTO site_usage.binding_shards VALUES('main',1,'hk',0)`, "23503")
	rejectSQL(t, db, `INSERT INTO site_usage.binding_shards VALUES('aliyun-hk',2,'hk',0)`, "23503")
	rejectSQL(t, db, `UPDATE site_usage.bindings SET prefix='site-usage/2/'`, "23514")
	rejectSQL(t, db, `UPDATE site_usage.accounts SET user_id=8 WHERE site_id='main' AND user_id=7`, "23514")
	rejectSQL(t, db, `DELETE FROM site_usage.accounts WHERE user_id=0`, "23514")
	rejectSQL(t, db, `UPDATE site_usage.binding_shards SET shard_id=1`, "23514")
	rejectSQL(t, db, `DELETE FROM site_usage.binding_shards`, "23514")
	rejectSQL(t, db, `INSERT INTO site_usage.bindings VALUES('aliyun-hk',2,'hk2','usage','producer',decode(repeat('02',32),'hex'),'project','usage','otherbucket','other/',1,'active')`, "23505")
	execSQL(t, db, `UPDATE site_usage.bindings SET state='frozen'`)
	var count int
	if err := db.QueryRow(`SELECT count(*) FROM site_usage.accounts WHERE user_id=7`).Scan(&count); err != nil || count != 3 {
		t.Fatal(count, err)
	}
}

func TestPGPublicRoleHasNoImplicitSchemaAccess(t *testing.T) {
	db := syntheticDB(t)
	if _, err := Migrate(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	defer execSQL(t, db, `DROP SCHEMA site_usage CASCADE`)
	execSQL(t, db, `CREATE ROLE p02_unprivileged NOLOGIN`)
	defer execSQL(t, db, `DROP ROLE p02_unprivileged`)
	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.Exec(`SET LOCAL ROLE p02_unprivileged`); err != nil {
		t.Fatal(err)
	}
	_, err = tx.Exec(`SELECT * FROM site_usage.accounts`)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "42501" {
		t.Fatal("PUBLIC could access identity tables", err)
	}
}
