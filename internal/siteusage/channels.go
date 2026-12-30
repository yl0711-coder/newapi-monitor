package siteusage

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

// ChannelsKind is a second record kind on the same transport: the complete
// channel list of the site at one moment. It is archived under its own prefix,
// so a reader that only knows usage batches never sees it.
const (
	ChannelsKind      = "channels"
	MaxChannelsBytes  = 256 << 10
	MaxSiteChannels   = 1000
	hkChannelsPrefix  = "site-usage/v1/site=" + HongKongSite + "/channels/at="
	channelStatusLast = 99
)

var channelHost = regexp.MustCompile(`^[a-z0-9._:-]{0,253}$`)

// SiteChannel carries the upstream host only: never a path, port, user info
// or key.
type SiteChannel struct {
	ID     int64  `json:"id"`
	Name   string `json:"name"`
	Status int    `json:"status"`
	Host   string `json:"host"`
}

type ChannelSnapshot struct {
	SchemaVersion int           `json:"schema_version"`
	Kind          string        `json:"record_kind"`
	Site          string        `json:"site_id"`
	CapturedAt    int64         `json:"captured_at"`
	Channels      []SiteChannel `json:"channels"`
}

func (s ChannelSnapshot) valid() bool {
	// An empty list would mark every channel as deleted; a site that has been
	// used always has channels, so it is refused as a failed read.
	if s.SchemaVersion != 1 || s.Kind != ChannelsKind || !ValidSite(s.Site) || s.CapturedAt <= 0 || s.CapturedAt > 9999999999 ||
		len(s.Channels) == 0 || len(s.Channels) > MaxSiteChannels {
		return false
	}
	last := int64(0)
	for _, c := range s.Channels {
		if c.ID <= last || c.Status < 0 || c.Status > channelStatusLast || len(c.Name) > 2048 || !utf8.ValidString(c.Name) ||
			!channelHost.MatchString(c.Host) {
			return false
		}
		last = c.ID
	}
	return true
}

// DecodeChannels accepts exactly the documented fields, like Decode.
func DecodeChannels(expectedSite string, body []byte) (ChannelSnapshot, error) {
	var s ChannelSnapshot
	if len(body) == 0 || len(body) > MaxChannelsBytes || !utf8.Valid(body) {
		return s, ErrRecord
	}
	top, err := exactFields(body, "schema_version", "record_kind", "site_id", "captured_at", "channels")
	if err != nil {
		return s, err
	}
	var items []json.RawMessage
	if json.Unmarshal(top["channels"], &items) != nil {
		return s, ErrRecord
	}
	for _, item := range items {
		if _, err := exactFields(item, "id", "name", "status", "host"); err != nil {
			return s, err
		}
	}
	if json.Unmarshal(body, &s) != nil || !s.valid() || s.Site != expectedSite {
		return ChannelSnapshot{}, ErrRecord
	}
	return s, nil
}

func exactFields(body []byte, keys ...string) (map[string]json.RawMessage, error) {
	fields, err := flatFields(body)
	if err != nil || len(fields) != len(keys) {
		return nil, ErrRecord
	}
	for _, key := range keys {
		if absent(fields, key) {
			return nil, ErrRecord
		}
	}
	return fields, nil
}

func makeChannelsArchive(s ChannelSnapshot) (archive, error) {
	if !s.valid() || s.Site != HongKongSite {
		return archive{}, ErrBatch
	}
	body, err := json.Marshal(s)
	if err != nil || len(body) > MaxChannelsBytes {
		return archive{}, ErrBatch
	}
	digest := hashBytes(body)
	return archive{id: digest, key: fmt.Sprintf("%s%010d-%s.json", hkChannelsPrefix, s.CapturedAt, digest), digest: digest, body: body}, nil
}

// checkChannelsArchive binds an object to its name: the name holds the digest.
func checkChannelsArchive(key string, body []byte) (ChannelSnapshot, error) {
	s, err := DecodeChannels(HongKongSite, body)
	if err != nil {
		return ChannelSnapshot{}, ErrBatch
	}
	a, err := makeChannelsArchive(s)
	if err != nil || a.key != key || !bytes.Equal(a.body, body) {
		return ChannelSnapshot{}, ErrBatch
	}
	return s, nil
}

// SnapshotSink stores one snapshot durably (create-only, verified on replay).
type SnapshotSink interface {
	PutChannels(context.Context, ChannelSnapshot) error
	PutNames(context.Context, NameSnapshot) error
}

func (s *S3Archive) PutChannels(ctx context.Context, snap ChannelSnapshot) error {
	a, err := makeChannelsArchive(snap)
	if err != nil {
		return err
	}
	return s.putSnapshot(ctx, a, MaxChannelsBytes)
}

func (s *S3Archive) putSnapshot(ctx context.Context, a archive, limit int64) error {
	sum, _ := hex.DecodeString(a.digest)
	_, err := s.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(s.bucket), Key: aws.String(a.key), Body: bytes.NewReader(a.body),
		IfNoneMatch: aws.String("*"), ContentType: aws.String("application/json"), ContentLength: aws.Int64(int64(len(a.body))),
		ChecksumSHA256: aws.String(base64.StdEncoding.EncodeToString(sum)),
	})
	var apiErr smithy.APIError
	if err != nil && (!errors.As(err, &apiErr) || apiErr.ErrorCode() != "PreconditionFailed") {
		return err
	}
	obj, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(a.key)})
	if err != nil {
		return err
	}
	stored, err := readObject(obj, limit)
	if err != nil {
		return err
	}
	if !bytes.Equal(stored, a.body) {
		return ErrConflict
	}
	return nil
}

func readObject(obj *s3.GetObjectOutput, limit int64) ([]byte, error) {
	if obj == nil || obj.Body == nil {
		return nil, ErrBatch
	}
	defer obj.Body.Close()
	body, err := io.ReadAll(io.LimitReader(obj.Body, limit+1))
	if err != nil {
		return nil, err
	}
	if len(body) == 0 || int64(len(body)) > limit {
		return nil, ErrBatch
	}
	return body, nil
}

type pageSnapshots struct {
	channels           []ChannelSnapshot
	names              []NameSnapshot
	badLists, badNames int
}

// splitSnapshots takes the channel and name snapshots out of a page; what
// remains is a usage page as before. An unusable snapshot is counted and dropped: it holds
// no usage, the next one replaces it, and it must not block the records behind.
func splitSnapshots(site string, items []Envelope) (usage []Envelope, p pageSnapshots) {
	usage = make([]Envelope, 0, len(items))
	for _, item := range items {
		switch item.Kind {
		case ChannelsKind:
			if s, err := DecodeChannels(site, item.Body); err != nil {
				p.badLists++
			} else {
				p.channels = append(p.channels, s)
			}
		case NamesKind:
			if s, err := DecodeNames(site, item.Body); err != nil {
				p.badNames++
			} else {
				p.names = append(p.names, s)
			}
		default:
			usage = append(usage, item)
		}
	}
	return usage, p
}

// The tables are additive and created on demand; user_version stays the same,
// so an older Monitor still opens the store after a rollback and ignores them.
const createChannelTables = `
CREATE TABLE IF NOT EXISTS site_channels (
    site_id TEXT NOT NULL,
    channel_id INTEGER NOT NULL,
    name TEXT NOT NULL,
    status INTEGER NOT NULL,
    host TEXT NOT NULL,
    deleted_at INTEGER NOT NULL,
    PRIMARY KEY (site_id, channel_id)
) STRICT, WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS site_channel_state (
    site_id TEXT PRIMARY KEY,
    captured_at INTEGER NOT NULL,
    object_key TEXT NOT NULL
) STRICT, WITHOUT ROWID;`

// ChannelInfo is the newest known state of one channel. DeletedAt is when a
// snapshot first no longer listed it; its host stays for its past usage.
type ChannelInfo struct {
	SiteChannel
	DeletedAt int64
}

func (s *SQLiteStore) channelTables(ctx context.Context) (bool, error) {
	var n int
	err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name IN ('site_channels','site_channel_state')").Scan(&n)
	return n == 2, err
}

// ReadChannels returns the channel list and when it was captured; zero means
// no snapshot was ever imported.
func (s *SQLiteStore) ReadChannels(ctx context.Context, site string) ([]ChannelInfo, int64, error) {
	ok, err := s.channelTables(ctx)
	if err != nil || !ok {
		return nil, 0, err
	}
	var at int64
	err = s.db.QueryRowContext(ctx, "SELECT captured_at FROM site_channel_state WHERE site_id=?", site).Scan(&at)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, 0, nil
	}
	if err != nil {
		return nil, 0, err
	}
	rows, err := s.db.QueryContext(ctx, "SELECT channel_id,name,status,host,deleted_at FROM site_channels WHERE site_id=? ORDER BY channel_id", site)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	var out []ChannelInfo
	for rows.Next() {
		var c ChannelInfo
		if err := rows.Scan(&c.ID, &c.Name, &c.Status, &c.Host, &c.DeletedAt); err != nil {
			return nil, 0, err
		}
		out = append(out, c)
	}
	return out, at, rows.Err()
}

func (s *SQLiteStore) applyChannels(ctx context.Context, key string, snap ChannelSnapshot) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `UPDATE site_channels SET deleted_at=? WHERE site_id=? AND deleted_at=0`, snap.CapturedAt, snap.Site); err != nil {
		return err
	}
	for _, c := range snap.Channels {
		if _, err := tx.ExecContext(ctx, `INSERT INTO site_channels VALUES (?,?,?,?,?,0)
ON CONFLICT (site_id, channel_id) DO UPDATE SET name=excluded.name, status=excluded.status, host=excluded.host, deleted_at=0`,
			snap.Site, c.ID, c.Name, c.Status, c.Host); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO site_channel_state VALUES (?,?,?)
ON CONFLICT (site_id) DO UPDATE SET captured_at=excluded.captured_at, object_key=excluded.object_key`, snap.Site, snap.CapturedAt, key); err != nil {
		return err
	}
	return tx.Commit()
}

// SyncChannels applies the newest archived snapshot, if it is newer than the
// stored one. Each snapshot is complete, so skipped older ones lose nothing.
func SyncChannels(ctx context.Context, r *ArchiveReader, s *SQLiteStore) (bool, error) {
	if _, err := s.db.ExecContext(ctx, createChannelTables); err != nil {
		return false, err
	}
	var after string
	err := s.db.QueryRowContext(ctx, "SELECT object_key FROM site_channel_state WHERE site_id=?", HongKongSite).Scan(&after)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	key, err := r.newestSnapshot(ctx, hkChannelsPrefix, after)
	if err != nil || key == "" {
		return false, err
	}
	obj, err := r.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(r.bucket), Key: aws.String(key)})
	if err != nil {
		return false, err
	}
	body, err := readObject(obj, MaxChannelsBytes)
	if err != nil {
		return false, err
	}
	snap, err := checkChannelsArchive(key, body)
	if err != nil {
		return false, fmt.Errorf("channel snapshot: %w", err)
	}
	return true, s.applyChannels(ctx, key, snap)
}

// newestSnapshot lists past the last applied object. Names start with the
// zero-padded capture time, so the greatest name is the newest snapshot.
func (r *ArchiveReader) newestSnapshot(ctx context.Context, prefix, after string) (string, error) {
	in := &s3.ListObjectsV2Input{Bucket: aws.String(r.bucket), Prefix: aws.String(prefix)}
	if after != "" {
		in.StartAfter = aws.String(after)
	}
	newest := after
	for range maxListPages {
		out, err := r.client.ListObjectsV2(ctx, in)
		if err != nil {
			return "", err
		}
		for _, o := range out.Contents {
			if key := aws.ToString(o.Key); strings.HasSuffix(key, ".json") && key > newest {
				newest = key
			}
		}
		if !aws.ToBool(out.IsTruncated) {
			if newest == after {
				return "", nil
			}
			return newest, nil
		}
		if in.ContinuationToken = out.NextContinuationToken; in.ContinuationToken == nil {
			return "", ErrBatch
		}
	}
	return "", fmt.Errorf("listing exceeded %d pages: %w", maxListPages, ErrBatch)
}
