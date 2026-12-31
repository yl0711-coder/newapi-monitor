package siteusage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"unicode/utf8"
)

// DetailsKind carries what the usage record leaves out: timing, text and
// billing evidence of each log, and whole logs that are not usage (top-ups,
// system entries, errors). The source removes everything internal from Other.
const (
	DetailsKind     = "details"
	MaxDetailsBytes = 256 << 10
	MaxDetailText   = 16 << 10
	maxDetails      = 500
	hkDetailsPrefix = "site-usage/v1/site=" + HongKongSite + "/details/at="
)

type LogDetail struct {
	ID               int64  `json:"id"`
	CreatedAt        int64  `json:"created_at"`
	Type             int    `json:"type"` // the source's own number: 1 top-up … 6 refund
	UserID           int64  `json:"user_id"`
	TokenID          int64  `json:"token_id"`
	Group            string `json:"group"`
	Model            string `json:"model"`
	RequestID        string `json:"request_id"`
	Quota            int64  `json:"quota"`
	PromptTokens     int64  `json:"prompt_tokens"`
	CompletionTokens int64  `json:"completion_tokens"`
	UseTime          *int64 `json:"use_time"`
	IsStream         *bool  `json:"is_stream"`
	Content          string `json:"content"`
	Other            string `json:"other"` // a JSON object, or empty
}

type DetailSnapshot struct {
	SchemaVersion int         `json:"schema_version"`
	Kind          string      `json:"record_kind"`
	Site          string      `json:"site_id"`
	CapturedAt    int64       `json:"captured_at"`
	Logs          []LogDetail `json:"logs"`
}

func (s DetailSnapshot) valid() bool {
	if s.SchemaVersion != 1 || s.Kind != DetailsKind || !ValidSite(s.Site) || s.CapturedAt <= 0 || s.CapturedAt > 9999999999 ||
		len(s.Logs) == 0 || len(s.Logs) > maxDetails {
		return false
	}
	seen := make(map[int64]bool, len(s.Logs))
	for _, l := range s.Logs {
		if seen[l.ID] || !l.valid() {
			return false
		}
		seen[l.ID] = true
	}
	return true
}

func (l LogDetail) valid() bool {
	if l.ID <= 0 || l.CreatedAt <= 0 || l.Type < 1 || l.Type > 6 || l.UserID < 0 || l.TokenID < 0 || l.PromptTokens < 0 || l.CompletionTokens < 0 ||
		len(l.Group) > 256 || len(l.Model) > 256 || len(l.RequestID) > 256 || len(l.Content) > MaxDetailText || len(l.Other) > MaxDetailText ||
		(l.UseTime != nil && *l.UseTime < 0) {
		return false
	}
	if l.Other == "" {
		return true
	}
	fields, err := flatFields([]byte(l.Other))
	if err != nil {
		return false
	}
	// A second check: operator and channel data must never be stored here.
	for _, key := range []string{"admin_info", "root_info", "audit_info", "channel_id", "channel_name", "channel_type"} {
		if _, ok := fields[key]; ok {
			return false
		}
	}
	return true
}

var detailKeys = []string{"id", "created_at", "type", "user_id", "token_id", "group", "model", "request_id", "quota",
	"prompt_tokens", "completion_tokens", "use_time", "is_stream", "content", "other"}

// DecodeDetails accepts exactly the documented fields, like DecodeChannels.
func DecodeDetails(expectedSite string, body []byte) (DetailSnapshot, error) {
	var s DetailSnapshot
	if len(body) == 0 || len(body) > MaxDetailsBytes || !utf8.Valid(body) {
		return s, ErrRecord
	}
	top, err := exactFields(body, "schema_version", "record_kind", "site_id", "captured_at", "logs")
	if err != nil {
		return s, err
	}
	var items []json.RawMessage
	if json.Unmarshal(top["logs"], &items) != nil {
		return s, ErrRecord
	}
	for _, item := range items {
		fields, err := flatFields(item)
		if err != nil || len(fields) != len(detailKeys) {
			return s, ErrRecord
		}
		for _, key := range detailKeys {
			_, present := fields[key]
			if !present || (key != "use_time" && key != "is_stream" && absent(fields, key)) {
				return s, ErrRecord
			}
		}
	}
	if json.Unmarshal(body, &s) != nil || !s.valid() || s.Site != expectedSite {
		return DetailSnapshot{}, ErrRecord
	}
	return s, nil
}

func makeDetailsArchive(s DetailSnapshot) (archive, error) {
	if !s.valid() || s.Site != HongKongSite {
		return archive{}, ErrBatch
	}
	body, err := json.Marshal(s)
	if err != nil || len(body) > MaxDetailsBytes {
		return archive{}, ErrBatch
	}
	digest := hashBytes(body)
	return archive{id: digest, key: fmt.Sprintf("%s%010d-%s.json", hkDetailsPrefix, s.CapturedAt, digest), digest: digest, body: body}, nil
}

func (s *S3Archive) PutDetails(ctx context.Context, snap DetailSnapshot) error {
	a, err := makeDetailsArchive(snap)
	if err != nil {
		return err
	}
	return s.putSnapshot(ctx, a, MaxDetailsBytes)
}

const createDetailTables = `
CREATE TABLE IF NOT EXISTS site_log_details (
    site_id TEXT NOT NULL,
    source_log_id INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    type INTEGER NOT NULL,
    user_id INTEGER NOT NULL,
    token_id INTEGER NOT NULL,
    group_name TEXT NOT NULL,
    model TEXT NOT NULL,
    request_id TEXT NOT NULL,
    quota INTEGER NOT NULL,
    prompt_tokens INTEGER NOT NULL,
    completion_tokens INTEGER NOT NULL,
    use_time INTEGER,
    is_stream INTEGER,
    content TEXT NOT NULL,
    other TEXT NOT NULL,
    PRIMARY KEY (site_id, source_log_id)
) STRICT, WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS site_log_details_user ON site_log_details (site_id, user_id, type, created_at);
CREATE TABLE IF NOT EXISTS site_log_detail_objects (
    object_key TEXT PRIMARY KEY
) STRICT, WITHOUT ROWID;`

// SyncDetails applies every archived object once; order does not matter. A
// damaged one is reported on every run and does not hold back the others.
func SyncDetails(ctx context.Context, r *ArchiveReader, s *SQLiteStore) error {
	_, err := r.eachNew(ctx, s, hkDetailsPrefix, "site_log_detail_objects", func(key string) error {
		body, err := r.fetchSnapshot(ctx, key, MaxDetailsBytes)
		if err != nil {
			return err
		}
		snap, err := DecodeDetails(HongKongSite, body)
		if err != nil {
			return fmt.Errorf("detail snapshot: %w", ErrBatch)
		}
		if a, err := makeDetailsArchive(snap); err != nil || a.key != key || !bytes.Equal(a.body, body) {
			return fmt.Errorf("detail snapshot: %w", ErrBatch)
		}
		return s.applyDetails(ctx, key, snap)
	})
	return err
}

// eachNew calls apply for every object not yet listed in the table; apply
// adds it there. It returns how many were applied.
func (r *ArchiveReader) eachNew(ctx context.Context, s *SQLiteStore, prefix, table string, apply func(key string) error) (int, error) {
	keys, err := r.snapshotKeys(ctx, prefix, "")
	if err != nil {
		return 0, err
	}
	applied, err := queryColumn[string](ctx, s.db, "SELECT object_key FROM "+table)
	if err != nil {
		return 0, err
	}
	done := make(map[string]bool, len(applied))
	for _, key := range applied {
		done[key] = true
	}
	n := 0
	var bad error
	for _, key := range keys {
		if done[key] {
			continue
		}
		if err := apply(key); errors.Is(err, ErrBatch) {
			bad = fmt.Errorf("%s: %w", key, err)
		} else if err != nil {
			return n, err
		} else {
			n++
		}
	}
	return n, bad
}

func (s *SQLiteStore) applyDetails(ctx context.Context, key string, snap DetailSnapshot) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	for _, l := range snap.Logs {
		if _, err := tx.ExecContext(ctx, "INSERT OR REPLACE INTO site_log_details VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", snap.Site, l.ID, l.CreatedAt,
			l.Type, l.UserID, l.TokenID, l.Group, l.Model, l.RequestID, l.Quota, l.PromptTokens, l.CompletionTokens, l.UseTime, l.IsStream, l.Content, l.Other); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO site_log_detail_objects VALUES (?)", key); err != nil {
		return err
	}
	return tx.Commit()
}
