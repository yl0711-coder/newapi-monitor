// Package wirev1 preserves the existing HK receiver's canonical wire encoding.
// Source epochs and storage authorization belong to registered intake bindings.
package wirev1

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"unicode/utf8"
)

const (
	MainSite       = "main"
	HongKongSite   = "aliyun-hk"
	MaxRecordBytes = 16 << 10
)

var ErrRecord = errors.New("invalid site usage record")

type Key struct {
	Site        string
	SourceLogID int64
}

// Quota is the source integer, not money. Refund sign is deliberately not
// reinterpreted here. Nil cache counters and missing channel labels stay nil.
type Record struct {
	SchemaVersion    int     `json:"schema_version"`
	Kind             string  `json:"record_kind"`
	Site             string  `json:"site_id"`
	SourceLogID      int64   `json:"source_log_id"`
	CreatedAt        int64   `json:"created_at"`
	EventType        string  `json:"event_type"`
	UserID           int64   `json:"user_id"`
	TokenID          int64   `json:"token_id"`
	ChannelID        int64   `json:"channel_id"`
	ChannelName      *string `json:"channel_name"`
	Group            string  `json:"group"`
	Model            string  `json:"model"`
	RequestID        string  `json:"request_id"`
	Quota            int64   `json:"quota"`
	PromptTokens     int64   `json:"prompt_tokens"`
	CompletionTokens int64   `json:"completion_tokens"`
	CacheReadTokens  *int64  `json:"cache_read_tokens"`
	CacheWriteTokens *int64  `json:"cache_write_tokens"`
}

func ValidSite(site string) bool { return site == MainSite || site == HongKongSite }
func (r Record) Key() Key        { return Key{r.Site, r.SourceLogID} }

var recordKeys = []string{"schema_version", "record_kind", "site_id", "source_log_id", "created_at", "event_type", "user_id", "token_id", "channel_id", "channel_name", "group", "model", "request_id", "quota", "prompt_tokens", "completion_tokens", "cache_read_tokens", "cache_write_tokens"}

// Decode accepts only the explicit versioned export. No raw content, other,
// usernames, IPs or arbitrary SLS tags can accidentally enter an archive.
// Smoke may be the four-field marker or the full eighteen-field test record.
func Decode(expectedSite, envelopeKind string, body []byte) (Record, bool, error) {
	if !ValidSite(expectedSite) || len(body) == 0 || len(body) > MaxRecordBytes || !utf8.Valid(body) {
		return Record{}, false, ErrRecord
	}
	fields, err := flatFields(body)
	if err != nil {
		return Record{}, false, ErrRecord
	}
	allowed := make(map[string]bool, len(recordKeys))
	for _, key := range recordKeys {
		allowed[key] = true
	}
	for key := range fields {
		if !allowed[key] {
			return Record{}, false, ErrRecord
		}
	}
	for _, key := range []string{"schema_version", "record_kind", "site_id", "created_at"} {
		if absent(fields, key) {
			return Record{}, false, ErrRecord
		}
	}
	var r Record
	if json.Unmarshal(body, &r) != nil || r.SchemaVersion != 1 || r.Site != expectedSite || r.Kind != envelopeKind || r.CreatedAt <= 0 {
		return Record{}, false, ErrRecord
	}
	if r.Kind == "smoke" {
		return Record{}, true, nil
	}
	if r.Kind != "usage" || len(fields) != len(recordKeys) {
		return Record{}, false, ErrRecord
	}
	for _, key := range recordKeys {
		if key != "channel_name" && key != "cache_read_tokens" && key != "cache_write_tokens" && absent(fields, key) {
			return Record{}, false, ErrRecord
		}
	}
	if !validUsage(r) {
		return Record{}, false, ErrRecord
	}
	return r, false, nil
}

func validUsage(r Record) bool {
	if !ValidSite(r.Site) || r.SchemaVersion != 1 || r.Kind != "usage" || r.CreatedAt <= 0 ||
		r.SourceLogID <= 0 || r.UserID < 0 || r.TokenID < 0 || r.ChannelID < 0 ||
		(r.EventType != "consume" && r.EventType != "refund") || r.PromptTokens < 0 || r.CompletionTokens < 0 ||
		(r.CacheReadTokens != nil && *r.CacheReadTokens < 0) || (r.CacheWriteTokens != nil && *r.CacheWriteTokens < 0) ||
		len(r.Group) > 256 || len(r.Model) == 0 || len(r.Model) > 256 || len(r.RequestID) > 256 ||
		(r.ChannelName != nil && len(*r.ChannelName) > 2048) {
		return false
	}
	return true
}

func absent(fields map[string]json.RawMessage, key string) bool {
	v, ok := fields[key]
	return !ok || bytes.Equal(bytes.TrimSpace(v), []byte("null"))
}

// Reject duplicate keys instead of allowing encoding/json's last-value wins
// behavior to hide an earlier site, quota or record-kind field.
func flatFields(body []byte) (map[string]json.RawMessage, error) {
	d := json.NewDecoder(bytes.NewReader(body))
	first, err := d.Token()
	if err != nil || first != json.Delim('{') {
		return nil, ErrRecord
	}
	fields := map[string]json.RawMessage{}
	for d.More() {
		t, err := d.Token()
		key, ok := t.(string)
		if err != nil || !ok {
			return nil, ErrRecord
		}
		if _, exists := fields[key]; exists {
			return nil, ErrRecord
		}
		var raw json.RawMessage
		if d.Decode(&raw) != nil {
			return nil, ErrRecord
		}
		fields[key] = raw
	}
	if _, err := d.Token(); err != nil {
		return nil, ErrRecord
	}
	var extra any
	if d.Decode(&extra) != io.EOF {
		return nil, ErrRecord
	}
	return fields, nil
}

// Fingerprint detects conflicting economic/dimension facts under the same
// site/log key. The source JOIN's mutable channel label is display metadata;
// a replay after a rename must not create a second charge or overwrite facts.
func (r Record) Fingerprint() (string, error) {
	r.ChannelName = nil
	b, err := json.Marshal(r)
	if err != nil {
		return "", err
	}
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:]), nil
}
