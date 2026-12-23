//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"errors"
	"testing"
	"testing/fstest"
)

// Astra UnknownRoot. Inspect both refusal and preservation, not just error !=nil.
func TestPGMigrationRejectsForeignEmptyOrMalformedRoot(t *testing.T) {
	for _, shape := range []string{
		"CREATE TABLE site_usage.schema_migrations(version int,name text,checksum bytea,min_reader int)",
		"CREATE VIEW site_usage.schema_migrations AS SELECT 1 AS version",
		"CREATE TABLE site_usage.schema_migrations(LIKE public.p02_template INCLUDING ALL)",
	} {
		t.Run(shape[:12], func(t *testing.T) {
			db := syntheticDB(t)
			execSQL(t, db, `CREATE TABLE public.p02_template(version int);CREATE SCHEMA site_usage;CREATE TABLE site_usage.prototype_only(id int);INSERT INTO site_usage.prototype_only VALUES(7);`+shape)
			defer execSQL(t, db, "DROP SCHEMA site_usage CASCADE;DROP TABLE public.p02_template")
			if _, err := Migrate(context.Background(), db); !errors.Is(err, ErrUnmanaged) {
				t.Fatal("foreign root adopted", err)
			}
			var id, count int
			if err := db.QueryRow("SELECT id FROM site_usage.prototype_only").Scan(&id); err != nil || id != 7 {
				t.Fatal("foreign row changed", err)
			}
			if err := db.QueryRow("SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='site_usage' AND c.relname='accounts'").Scan(&count); err != nil || count != 0 {
				t.Fatal("partial DDL", count, err)
			}
		})
	}
	db := syntheticDB(t)
	execSQL(t, db, createHistory)
	defer execSQL(t, db, "DROP SCHEMA site_usage CASCADE")
	if _, err := Migrate(context.Background(), db); !errors.Is(err, ErrUnmanaged) {
		t.Fatal("even exact but empty preexisting ledger must refuse", err)
	}
}

func TestPGMigrationExpandsAllCommittedFoundations(t *testing.T) {
	steps, err := loadMigrations(migrationFiles)
	if err != nil {
		t.Fatal(err)
	}
	for v := 1; v < len(steps); v++ {
		t.Run(steps[v-1].Name, func(t *testing.T) {
			db := syntheticDB(t)
			old := fstest.MapFS{}
			for _, s := range steps[:v] {
				old[s.Name] = &fstest.MapFile{Data: []byte(s.SQL)}
			}
			if _, err := migrate(context.Background(), db, old); err != nil {
				t.Fatal(err)
			}
			defer execSQL(t, db, "DROP SCHEMA site_usage CASCADE")
			if n, e := Migrate(context.Background(), db); e != nil || n != len(steps)-v {
				t.Fatal(n, e)
			}
			if n, e := Migrate(context.Background(), db); e != nil || n != 0 {
				t.Fatal(n, e)
			}
		})
	}
}
