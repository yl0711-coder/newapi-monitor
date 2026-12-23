package pgstore

import (
	"context"
	"database/sql"
	"sort"
)

// A legitimate committed root is never empty: initial DDL + receipts commit
// together. Merely finding a relation with this name is not adoption authority.
func validateHistoryRoot(ctx context.Context, tx *sql.Tx) error {
	var ordinary, owned bool
	err := tx.QueryRowContext(ctx, `SELECT c.relkind='r' AND c.relpersistence='p',
 c.relowner=n.nspowner FROM pg_catalog.pg_class c
 JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
 WHERE n.nspname='site_usage' AND c.relname='schema_migrations'`).Scan(&ordinary, &owned)
	if err != nil || !ordinary || !owned {
		return ErrUnmanaged
	}
	rows, err := tx.QueryContext(ctx, `SELECT attname||':'||pg_catalog.format_type(atttypid,atttypmod)||':'||attnotnull::text
 FROM pg_catalog.pg_attribute WHERE attrelid='site_usage.schema_migrations'::regclass AND attnum>0 AND NOT attisdropped ORDER BY attnum`)
	if err != nil {
		return err
	}
	var columns []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			rows.Close()
			return err
		}
		columns = append(columns, s)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	want := []string{"version:integer:true", "name:text:true", "checksum:bytea:true", "min_reader:integer:true", "applied_at:timestamp with time zone:true"}
	if !equalStrings(columns, want) {
		return ErrUnmanaged
	}
	return validateHistoryConstraints(ctx, tx)
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func validateHistoryConstraints(ctx context.Context, tx *sql.Tx) error {
	rows, err := tx.QueryContext(ctx, `SELECT pg_catalog.pg_get_constraintdef(oid) FROM pg_catalog.pg_constraint
 WHERE conrelid='site_usage.schema_migrations'::regclass AND convalidated AND NOT condeferrable`)
	if err != nil {
		return err
	}
	var got []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			rows.Close()
			return err
		}
		got = append(got, s)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	want := []string{"PRIMARY KEY (version)", "UNIQUE (name)", "CHECK ((version > 0))",
		"CHECK ((octet_length(checksum) = 32))", "CHECK (((min_reader >= 1) AND (min_reader <= version)))"}
	sort.Strings(got)
	sort.Strings(want)
	if !equalStrings(got, want) {
		return ErrUnmanaged
	}
	var nonempty bool
	if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM site_usage.schema_migrations)").Scan(&nonempty); err != nil {
		return err
	}
	if !nonempty {
		return ErrUnmanaged
	}
	return nil
}
