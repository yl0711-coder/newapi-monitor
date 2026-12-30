package siteusage

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// NamesKind is a third record kind on the same transport: the names of the
// users, and of the tokens that have usage. Like the channel list it is archived under
// its own prefix, so older readers never see it.
const (
	NamesKind     = "names"
	MaxNamesBytes = 256 << 10
	maxNames      = 5000 // of each kind
	hkNamesPrefix = "site-usage/v1/site=" + HongKongSite + "/names/at="
	maxNameHits   = 500

	NameUser  = "user"
	NameToken = "token"
)

type SiteName struct {
	ID   int64  `json:"id"`
	Name string `json:"name"`
}

type NameSnapshot struct {
	SchemaVersion int        `json:"schema_version"`
	Kind          string     `json:"record_kind"`
	Site          string     `json:"site_id"`
	CapturedAt    int64      `json:"captured_at"`
	Users         []SiteName `json:"users"`
	Tokens        []SiteName `json:"tokens"`
}

func (s NameSnapshot) valid() bool {
	if s.SchemaVersion != 1 || s.Kind != NamesKind || !ValidSite(s.Site) || s.CapturedAt <= 0 || s.CapturedAt > 9999999999 ||
		s.Users == nil || s.Tokens == nil {
		return false
	}
	for _, list := range [][]SiteName{s.Users, s.Tokens} {
		last := int64(0)
		if len(list) > maxNames {
			return false
		}
		for _, n := range list {
			if n.ID <= last || len(n.Name) > 2048 || !utf8.ValidString(n.Name) {
				return false
			}
			last = n.ID
		}
	}
	return true
}

// DecodeNames accepts exactly the documented fields, like DecodeChannels.
func DecodeNames(expectedSite string, body []byte) (NameSnapshot, error) {
	var s NameSnapshot
	if len(body) == 0 || len(body) > MaxNamesBytes || !utf8.Valid(body) {
		return s, ErrRecord
	}
	top, err := exactFields(body, "schema_version", "record_kind", "site_id", "captured_at", "users", "tokens")
	if err != nil {
		return s, err
	}
	for _, key := range []string{"users", "tokens"} {
		var items []json.RawMessage
		if json.Unmarshal(top[key], &items) != nil {
			return s, ErrRecord
		}
		for _, item := range items {
			if _, err := exactFields(item, "id", "name"); err != nil {
				return s, err
			}
		}
	}
	if json.Unmarshal(body, &s) != nil || !s.valid() || s.Site != expectedSite {
		return NameSnapshot{}, ErrRecord
	}
	return s, nil
}

func makeNamesArchive(s NameSnapshot) (archive, error) {
	if !s.valid() || s.Site != HongKongSite {
		return archive{}, ErrBatch
	}
	body, err := json.Marshal(s)
	if err != nil || len(body) > MaxNamesBytes {
		return archive{}, ErrBatch
	}
	digest := hashBytes(body)
	return archive{id: digest, key: fmt.Sprintf("%s%010d-%s.json", hkNamesPrefix, s.CapturedAt, digest), digest: digest, body: body}, nil
}

func (s *S3Archive) PutNames(ctx context.Context, snap NameSnapshot) error {
	a, err := makeNamesArchive(snap)
	if err != nil {
		return err
	}
	return s.putSnapshot(ctx, a, MaxNamesBytes)
}

// Names are only ever added or changed: a removed user keeps the name its past
// usage is shown under. Additive like the channel tables.
const createNameTables = `
CREATE TABLE IF NOT EXISTS site_names (
    site_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    id INTEGER NOT NULL,
    name TEXT NOT NULL,
    PRIMARY KEY (site_id, kind, id)
) STRICT, WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS site_name_state (
    site_id TEXT PRIMARY KEY,
    captured_at INTEGER NOT NULL,
    object_key TEXT NOT NULL
) STRICT, WITHOUT ROWID;`

func (s *SQLiteStore) nameTables(ctx context.Context) (bool, error) {
	var n int
	err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name IN ('site_names','site_name_state')").Scan(&n)
	return n == 2, err
}

// NamesAt is when the newest imported names were read at the source; zero
// means none were ever imported.
func (s *SQLiteStore) NamesAt(ctx context.Context, site string) (int64, error) {
	if ok, err := s.nameTables(ctx); err != nil || !ok {
		return 0, err
	}
	var at int64
	err := s.db.QueryRowContext(ctx, "SELECT captured_at FROM site_name_state WHERE site_id=?", site).Scan(&at)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return at, err
}

// ReadNames returns the known, non-empty names of one kind by ID.
func (s *SQLiteStore) ReadNames(ctx context.Context, site, kind string) (map[int64]string, error) {
	out := map[int64]string{}
	if ok, err := s.nameTables(ctx); err != nil || !ok {
		return out, err
	}
	rows, err := s.db.QueryContext(ctx, "SELECT id,name FROM site_names WHERE site_id=? AND kind=? AND name<>''", site, kind)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		var name string
		if err := rows.Scan(&id, &name); err != nil {
			return nil, err
		}
		out[id] = name
	}
	return out, rows.Err()
}

// ErrTooManyNames asks for a narrower name filter.
var ErrTooManyNames = errors.New("too many matching names")

// FindNames returns the IDs whose name matches, ignoring ASCII case like the
// main site. With like, name is a LIKE pattern escaped with '!'.
func (s *SQLiteStore) FindNames(ctx context.Context, site, kind, name string, like bool) ([]int64, error) {
	if ok, err := s.nameTables(ctx); err != nil || !ok {
		return nil, err
	}
	clause := "name=? COLLATE NOCASE"
	if like {
		clause = "name LIKE ? ESCAPE '!'"
	}
	rows, err := s.db.QueryContext(ctx, "SELECT id FROM site_names WHERE site_id=? AND kind=? AND "+clause+" ORDER BY id LIMIT ?", site, kind, name, maxNameHits+1)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	if len(out) > maxNameHits {
		return nil, ErrTooManyNames
	}
	return out, rows.Err()
}

func (s *SQLiteStore) applyNames(ctx context.Context, key string, snap NameSnapshot) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	for _, l := range []struct {
		kind string
		list []SiteName
	}{{NameUser, snap.Users}, {NameToken, snap.Tokens}} {
		for _, n := range l.list {
			if _, err := tx.ExecContext(ctx, `INSERT INTO site_names VALUES (?,?,?,?)
ON CONFLICT (site_id, kind, id) DO UPDATE SET name=excluded.name WHERE name<>excluded.name`, snap.Site, l.kind, n.ID, n.Name); err != nil {
				return err
			}
		}
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO site_name_state VALUES (?,?,?)
ON CONFLICT (site_id) DO UPDATE SET captured_at=excluded.captured_at, object_key=excluded.object_key`, snap.Site, snap.CapturedAt, key); err != nil {
		return err
	}
	return tx.Commit()
}

// SyncNames applies the newest archived names, if newer than the stored ones.
func SyncNames(ctx context.Context, r *ArchiveReader, s *SQLiteStore) (bool, error) {
	if _, err := s.db.ExecContext(ctx, createNameTables); err != nil {
		return false, err
	}
	var after string
	err := s.db.QueryRowContext(ctx, "SELECT object_key FROM site_name_state WHERE site_id=?", HongKongSite).Scan(&after)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	key, err := r.newestSnapshot(ctx, hkNamesPrefix, after)
	if err != nil || key == "" {
		return false, err
	}
	obj, err := r.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(r.bucket), Key: aws.String(key)})
	if err != nil {
		return false, err
	}
	body, err := readObject(obj, MaxNamesBytes)
	if err != nil {
		return false, err
	}
	snap, err := DecodeNames(HongKongSite, body)
	if err != nil {
		return false, fmt.Errorf("name snapshot: %w", ErrBatch)
	}
	// The object name holds the digest of the exact canonical bytes.
	if a, err := makeNamesArchive(snap); err != nil || a.key != key || !bytes.Equal(a.body, body) {
		return false, fmt.Errorf("name snapshot: %w", ErrBatch)
	}
	return true, s.applyNames(ctx, key, snap)
}
