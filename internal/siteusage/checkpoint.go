package siteusage

import (
	"context"
	"database/sql"
	"errors"
	"math"
)

const cursorApplicationID = 0x53494355

const checkpointSchema = `
CREATE TABLE hk_transport_cursor (
    shard_id INTEGER NOT NULL PRIMARY KEY,
    project TEXT NOT NULL CHECK (project <> ''),
    cursor TEXT NOT NULL,
    generation INTEGER NOT NULL CHECK (generation >= 0),
    last_batch TEXT NOT NULL
) STRICT, WITHOUT ROWID;
PRAGMA application_id=0x53494355;
PRAGMA user_version=2;`

// SQLiteCheckpoint is for one staged receiving host, with CAS useful even
// across processes on the same supported local disk. It does not share the
// live bridge's DynamoDB or the Monitor usage store. A multi-host receiver
// needs a remote CAS implementation before it can be deployed.
type SQLiteCheckpoint struct {
	db *sql.DB
}

func OpenSQLiteCheckpoint(ctx context.Context, db *sql.DB) (*SQLiteCheckpoint, error) {
	if db == nil {
		return nil, ErrStore
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	if err := ensureCheckpointSchema(ctx, tx); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &SQLiteCheckpoint{db: db}, nil
}

func ensureCheckpointSchema(ctx context.Context, tx *sql.Tx) error {
	var app, version int
	if err := tx.QueryRowContext(ctx, "PRAGMA application_id").Scan(&app); err != nil {
		return err
	}
	if err := tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
		return err
	}
	// Version 2 pins the SLS project next to each shard; version 1 was only
	// used in staging tests and is rejected rather than migrated.
	if app == cursorApplicationID && version == 2 {
		return nil
	}
	if app != 0 || version != 0 {
		return ErrStore
	}
	var hasObjects bool
	if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM sqlite_master)").Scan(&hasObjects); err != nil {
		return err
	}
	if hasObjects {
		return ErrStore
	}
	_, err := tx.ExecContext(ctx, checkpointSchema)
	return err
}

// Seed sets an explicit transport cursor once. Nothing chooses a timestamp or
// starts a historic replay automatically.
func (s *SQLiteCheckpoint) Seed(ctx context.Context, binding Binding, cursor string) error {
	if !binding.valid() || !validCursor(cursor) {
		return ErrCheckpoint
	}
	res, err := s.db.ExecContext(ctx, "INSERT INTO hk_transport_cursor VALUES (?,?,?,0,'') ON CONFLICT DO NOTHING",
		binding.ShardID, binding.Project, cursor)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrCheckpoint
	}
	return nil
}

func (s *SQLiteCheckpoint) Read(ctx context.Context, binding Binding) (CursorState, error) {
	var state CursorState
	if !binding.valid() {
		return state, ErrCheckpoint
	}
	err := s.db.QueryRowContext(ctx, "SELECT cursor,generation FROM hk_transport_cursor WHERE shard_id=? AND project=?",
		binding.ShardID, binding.Project).Scan(&state.Cursor, &state.Generation)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && !validCursor(state.Cursor)) {
		return CursorState{}, ErrCheckpoint
	}
	return state, err
}

func (s *SQLiteCheckpoint) Advance(ctx context.Context, binding Binding, gen uint64, from, to, id string) error {
	if !binding.valid() || gen >= math.MaxInt64 || from == to || !validCursor(from) || !validCursor(to) || !validDigest(id) {
		return ErrCheckpoint
	}
	res, err := s.db.ExecContext(ctx, `UPDATE hk_transport_cursor SET cursor=?,generation=generation+1,last_batch=?
WHERE shard_id=? AND project=? AND cursor=? AND generation=?`, to, id, binding.ShardID, binding.Project, from, gen)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil || n == 1 {
		return err
	}
	var ok bool
	err = s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM hk_transport_cursor
WHERE shard_id=? AND project=? AND cursor=? AND generation=? AND last_batch=?)`, binding.ShardID, binding.Project, to, gen+1, id).Scan(&ok)
	if err != nil {
		return err
	}
	if !ok {
		return ErrCheckpoint
	}
	return nil
}
