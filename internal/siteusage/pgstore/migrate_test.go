package pgstore

import (
	"context"
	"testing"
	"testing/fstest"
)

func TestMigrationFilesAreOrderedNonEmptyAndChecksummed(t *testing.T) {
	steps, err := loadMigrations(migrationFiles)
	if err != nil || len(steps) != 20 || steps[19].Version != 20 || len(steps[0].SQL) == 0 {
		t.Fatal("invalid migration sequence", len(steps), err)
	}
	for _, files := range []fstest.MapFS{
		{},
		{"migrations/0002_gap.sql": {Data: []byte("SELECT 1")}},
		{"migrations/0001_empty.sql": {Data: []byte(" \n")}},
		{"migrations/x_bad.sql": {Data: []byte("SELECT 1")}},
	} {
		if _, err := loadMigrations(files); err == nil {
			t.Fatal("invalid history accepted")
		}
	}
	changed := fstest.MapFS{"migrations/0001_identity.sql": {Data: []byte(steps[0].SQL + "\n")}}
	next, err := loadMigrations(changed)
	if err != nil || next[0].Digest == steps[0].Digest {
		t.Fatal("SQL change not detected", err)
	}
}

func TestMissingDedicatedDBIsRejectedWithoutFallback(t *testing.T) {
	if _, err := Migrate(context.Background(), nil); err == nil {
		t.Fatal("missing DB accepted")
	}
	if err := CheckCompatibility(context.Background(), nil); err == nil {
		t.Fatal("missing DB accepted")
	}
	if err := CheckWriterCompatibility(context.Background(), nil); err == nil {
		t.Fatal("missing writer DB accepted")
	}
}
