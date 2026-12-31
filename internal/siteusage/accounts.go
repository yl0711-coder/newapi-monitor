package siteusage

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
)

// AccountsKind is the balance and lifetime consumption of every user and the
// lifetime consumption of every token at one moment, never a token key.
const (
	AccountsKind     = "accounts"
	MaxAccountsBytes = 256 << 10
	hkAccountsPrefix = "site-usage/v1/site=" + HongKongSite + "/accounts/at="
)

type SiteAccount struct {
	ID        int64 `json:"id"`
	Quota     int64 `json:"quota"` // may be negative
	UsedQuota int64 `json:"used_quota"`
	CreatedAt int64 `json:"created_at"`
}

type SiteToken struct {
	ID        int64  `json:"id"`
	UserID    int64  `json:"user_id"`
	Group     string `json:"group"`
	UsedQuota int64  `json:"used_quota"`
	Deleted   bool   `json:"deleted"`
}

type AccountSnapshot struct {
	SchemaVersion int           `json:"schema_version"`
	Kind          string        `json:"record_kind"`
	Site          string        `json:"site_id"`
	CapturedAt    int64         `json:"captured_at"`
	Users         []SiteAccount `json:"users"`
	Tokens        []SiteToken   `json:"tokens"`
}

func (s AccountSnapshot) valid() bool {
	// A site in use always has users; an empty list is a failed read.
	if s.SchemaVersion != 1 || s.Kind != AccountsKind || !ValidSite(s.Site) || s.CapturedAt <= 0 || s.CapturedAt > 9999999999 ||
		len(s.Users) == 0 || s.Tokens == nil {
		return false
	}
	last := int64(0)
	for _, u := range s.Users {
		if u.ID <= last || u.CreatedAt < 0 {
			return false
		}
		last = u.ID
	}
	last = 0
	for _, t := range s.Tokens {
		if t.ID <= last || t.UserID < 0 || len(t.Group) > 256 {
			return false
		}
		last = t.ID
	}
	return true
}

// DecodeAccounts accepts exactly the documented fields, like DecodeChannels.
func DecodeAccounts(expectedSite string, body []byte) (AccountSnapshot, error) {
	var s AccountSnapshot
	if len(body) == 0 || len(body) > MaxAccountsBytes {
		return s, ErrRecord
	}
	top, err := exactFields(body, "schema_version", "record_kind", "site_id", "captured_at", "users", "tokens")
	if err != nil {
		return s, err
	}
	for key, fields := range map[string][]string{"users": {"id", "quota", "used_quota", "created_at"},
		"tokens": {"id", "user_id", "group", "used_quota", "deleted"}} {
		var items []json.RawMessage
		if json.Unmarshal(top[key], &items) != nil {
			return s, ErrRecord
		}
		for _, item := range items {
			if _, err := exactFields(item, fields...); err != nil {
				return s, err
			}
		}
	}
	if json.Unmarshal(body, &s) != nil || !s.valid() || s.Site != expectedSite {
		return AccountSnapshot{}, ErrRecord
	}
	return s, nil
}

func makeAccountsArchive(s AccountSnapshot) (archive, error) {
	if !s.valid() || s.Site != HongKongSite {
		return archive{}, ErrBatch
	}
	body, err := json.Marshal(s)
	if err != nil || len(body) > MaxAccountsBytes {
		return archive{}, ErrBatch
	}
	digest := hashBytes(body)
	return archive{id: digest, key: fmt.Sprintf("%s%010d-%s.json", hkAccountsPrefix, s.CapturedAt, digest), digest: digest, body: body}, nil
}

func (s *S3Archive) PutAccounts(ctx context.Context, snap AccountSnapshot) error {
	a, err := makeAccountsArchive(snap)
	if err != nil {
		return err
	}
	return s.putSnapshot(ctx, a, MaxAccountsBytes)
}

// Additive like the channel tables.
const createAccountTables = `
CREATE TABLE IF NOT EXISTS site_accounts (
    site_id TEXT NOT NULL,
    user_id INTEGER NOT NULL,
    quota INTEGER NOT NULL,
    used_quota INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (site_id, user_id)
) STRICT, WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS site_tokens (
    site_id TEXT NOT NULL,
    token_id INTEGER NOT NULL,
    user_id INTEGER NOT NULL,
    group_name TEXT NOT NULL,
    used_quota INTEGER NOT NULL,
    deleted INTEGER NOT NULL,
    PRIMARY KEY (site_id, token_id)
) STRICT, WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS site_account_state (
    site_id TEXT PRIMARY KEY,
    captured_at INTEGER NOT NULL,
    object_key TEXT NOT NULL
) STRICT, WITHOUT ROWID;`

// SyncAccounts applies the newest snapshot. Each one is complete, so it
// replaces the previous one: a removed user has no balance.
func SyncAccounts(ctx context.Context, r *ArchiveReader, s *SQLiteStore) error {
	var after string
	err := s.db.QueryRowContext(ctx, "SELECT object_key FROM site_account_state WHERE site_id=?", HongKongSite).Scan(&after)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	key, err := r.newestSnapshot(ctx, hkAccountsPrefix, after)
	if err != nil || key == "" {
		return err
	}
	body, err := r.fetchSnapshot(ctx, key, MaxAccountsBytes)
	if err != nil {
		return err
	}
	snap, err := DecodeAccounts(HongKongSite, body)
	if err != nil {
		return fmt.Errorf("account snapshot: %w", ErrBatch)
	}
	if a, err := makeAccountsArchive(snap); err != nil || a.key != key || !bytes.Equal(a.body, body) {
		return fmt.Errorf("account snapshot: %w", ErrBatch)
	}
	return s.applyAccounts(ctx, key, snap)
}

func (s *SQLiteStore) applyAccounts(ctx context.Context, key string, snap AccountSnapshot) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	for _, table := range []string{"site_accounts", "site_tokens"} {
		if _, err := tx.ExecContext(ctx, "DELETE FROM "+table+" WHERE site_id=?", snap.Site); err != nil {
			return err
		}
	}
	for _, u := range snap.Users {
		if _, err := tx.ExecContext(ctx, "INSERT INTO site_accounts VALUES (?,?,?,?,?)", snap.Site, u.ID, u.Quota, u.UsedQuota, u.CreatedAt); err != nil {
			return err
		}
	}
	for _, t := range snap.Tokens {
		if _, err := tx.ExecContext(ctx, "INSERT INTO site_tokens VALUES (?,?,?,?,?,?)", snap.Site, t.ID, t.UserID, t.Group, t.UsedQuota, t.Deleted); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO site_account_state VALUES (?,?,?)
ON CONFLICT (site_id) DO UPDATE SET captured_at=excluded.captured_at, object_key=excluded.object_key`, snap.Site, snap.CapturedAt, key); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *SQLiteStore) hasTable(ctx context.Context, name string) (bool, error) {
	var n int
	err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?", name).Scan(&n)
	return n == 1, err
}

// AccountsAt is when the stored balances were read; zero means never.
func (s *SQLiteStore) AccountsAt(ctx context.Context, site string) (int64, error) {
	if ok, err := s.hasTable(ctx, "site_account_state"); err != nil || !ok {
		return 0, err
	}
	var at int64
	err := s.db.QueryRowContext(ctx, "SELECT COALESCE(MAX(captured_at),0) FROM site_account_state WHERE site_id=?", site).Scan(&at)
	return at, err
}

// ReadAccounts returns the given users and all their tokens. An empty list
// reads nothing.
func (s *SQLiteStore) ReadAccounts(ctx context.Context, site string, userIDs []int64) (users map[int64]SiteAccount, tokens map[int64]SiteToken, err error) {
	users, tokens = map[int64]SiteAccount{}, map[int64]SiteToken{}
	if ok, err := s.hasTable(ctx, "site_account_state"); err != nil || !ok || len(userIDs) == 0 {
		return users, tokens, err
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = tx.Rollback() }()
	clause, ids := idClause("user_id", userIDs)
	args := append([]any{site}, ids...)
	var u SiteAccount
	if err := eachRow(ctx, tx, "SELECT user_id,quota,used_quota,created_at FROM site_accounts WHERE site_id=? AND "+clause, args,
		[]any{&u.ID, &u.Quota, &u.UsedQuota, &u.CreatedAt}, func() { users[u.ID] = u }); err != nil {
		return nil, nil, err
	}
	var t SiteToken
	err = eachRow(ctx, tx, "SELECT token_id,user_id,group_name,used_quota,deleted FROM site_tokens WHERE site_id=? AND "+clause, args,
		[]any{&t.ID, &t.UserID, &t.Group, &t.UsedQuota, &t.Deleted}, func() { tokens[t.ID] = t })
	return users, tokens, err
}
