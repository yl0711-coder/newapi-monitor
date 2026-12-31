package siteusage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// hkFirstUsage is 2026-12-07 00:00 Beijing, the day the site was first used.
const hkFirstUsage = 1796572800

// Past usage belongs to the upstream and name of its own time. A period starts
// at from_ts and ends where the next one of the same ID starts. observed=0
// marks a start before the first list that showed the channel: its host is
// assumed to be the first one seen. Names have no such row; before the first
// one the name is unknown.
const createPeriodTables = `
CREATE TABLE IF NOT EXISTS site_channel_periods (
    site_id TEXT NOT NULL,
    channel_id INTEGER NOT NULL,
    from_ts INTEGER NOT NULL,
    host TEXT NOT NULL,
    observed INTEGER NOT NULL CHECK (observed IN (0,1)),
    PRIMARY KEY (site_id, channel_id, from_ts)
) STRICT, WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS site_name_periods (
    site_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    id INTEGER NOT NULL,
    from_ts INTEGER NOT NULL,
    name TEXT NOT NULL,
    PRIMARY KEY (site_id, kind, id, from_ts)
) STRICT, WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS site_period_state (
    site_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    object_key TEXT NOT NULL,
    PRIMARY KEY (site_id, kind)
) STRICT, WITHOUT ROWID;`

// SyncPeriods replays every archived list in order, unlike SyncChannels and
// SyncNames, which only need the newest.
func SyncPeriods(ctx context.Context, r *ArchiveReader, s *SQLiteStore) error {
	if _, err := s.db.ExecContext(ctx, createPeriodTables); err != nil {
		return err
	}
	return errors.Join(
		s.replay(ctx, r, ChannelsKind, hkChannelsPrefix, func(key string) (periodWriter, error) {
			snap, err := r.fetchChannels(ctx, key)
			return snap.writePeriods, err
		}),
		s.replay(ctx, r, NamesKind, hkNamesPrefix, func(key string) (periodWriter, error) {
			snap, err := r.fetchNames(ctx, key)
			return snap.writePeriods, err
		}))
}

type periodWriter func(context.Context, *sql.Tx) error

func (s *SQLiteStore) replay(ctx context.Context, r *ArchiveReader, kind, prefix string, read func(string) (periodWriter, error)) error {
	var after string
	err := s.db.QueryRowContext(ctx, "SELECT object_key FROM site_period_state WHERE site_id=? AND kind=?", HongKongSite, kind).Scan(&after)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	keys, err := r.snapshotKeys(ctx, prefix, after)
	if err != nil {
		return err
	}
	var bad error
	for _, key := range keys {
		write, err := read(key)
		if errors.Is(err, ErrBatch) {
			// Passed over: lists repeat hourly, so the next one has the same facts.
			bad = fmt.Errorf("%s: %w", key, err)
			write = func(context.Context, *sql.Tx) error { return nil }
		} else if err != nil {
			return err
		}
		if err := s.writePeriods(ctx, kind, key, write); err != nil {
			return err
		}
	}
	return bad
}

func (s *SQLiteStore) writePeriods(ctx context.Context, kind, key string, write periodWriter) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := write(ctx, tx); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO site_period_state VALUES (?,?,?)
ON CONFLICT (site_id, kind) DO UPDATE SET object_key=excluded.object_key`, HongKongSite, kind, key); err != nil {
		return err
	}
	return tx.Commit()
}

func (s ChannelSnapshot) writePeriods(ctx context.Context, tx *sql.Tx) error {
	for _, c := range s.Channels {
		var host string
		err := tx.QueryRowContext(ctx, `SELECT host FROM site_channel_periods WHERE site_id=? AND channel_id=? ORDER BY from_ts DESC LIMIT 1`,
			s.Site, c.ID).Scan(&host)
		first := errors.Is(err, sql.ErrNoRows)
		if err != nil && !first {
			return err
		}
		if first && s.CapturedAt > hkFirstUsage {
			if _, err := tx.ExecContext(ctx, "INSERT INTO site_channel_periods VALUES (?,?,?,?,0)", s.Site, c.ID, hkFirstUsage, c.Host); err != nil {
				return err
			}
		}
		if first || host != c.Host {
			if _, err := tx.ExecContext(ctx, `INSERT INTO site_channel_periods VALUES (?,?,?,?,1)
ON CONFLICT (site_id, channel_id, from_ts) DO UPDATE SET host=excluded.host, observed=1`, s.Site, c.ID, s.CapturedAt, c.Host); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s NameSnapshot) writePeriods(ctx context.Context, tx *sql.Tx) error {
	for kind, list := range map[string][]SiteName{NameUser: s.Users, NameToken: s.Tokens} {
		for _, n := range list {
			if _, err := tx.ExecContext(ctx, `INSERT INTO site_name_periods SELECT ?1,?2,?3,?4,?5
WHERE COALESCE((SELECT name<>?5 FROM site_name_periods WHERE site_id=?1 AND kind=?2 AND id=?3 ORDER BY from_ts DESC LIMIT 1),1)
ON CONFLICT (site_id, kind, id, from_ts) DO UPDATE SET name=excluded.name`, s.Site, kind, n.ID, s.CapturedAt, n.Name); err != nil {
				return err
			}
		}
	}
	return nil
}
