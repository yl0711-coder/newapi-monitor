package siteusage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// maxListPages bounds one scan (1000 keys per page). At the current pace a
// 90-day prefix is well under 30 pages; reaching the bound is an error so a
// partial listing is never mistaken for a complete one.
const maxListPages = 400

// S3Reader is what Monitor needs: list the Hong Kong prefix and read objects.
// It has no write, delete or cursor ability.
type S3Reader interface {
	ListObjectsV2(context.Context, *s3.ListObjectsV2Input, ...func(*s3.Options)) (*s3.ListObjectsV2Output, error)
	GetObject(context.Context, *s3.GetObjectInput, ...func(*s3.Options)) (*s3.GetObjectOutput, error)
}

type ArchiveReader struct {
	client S3Reader
	bucket string
}

func NewArchiveReader(client S3Reader, bucket string) (*ArchiveReader, error) {
	if client == nil || bucket == "" || bucket != strings.TrimSpace(bucket) {
		return nil, ErrBatch
	}
	return &ArchiveReader{client: client, bucket: bucket}, nil
}

// batchIDFromKey returns the batch ID of a canonical archive key, or "" for
// anything else found under the prefix (which is then reported, not read).
func batchIDFromKey(key string) string {
	rest, ok := strings.CutPrefix(key, hkArchivePrefix)
	id, end := strings.CutSuffix(rest, ".json")
	if !ok || !end || !validDigest(id) {
		return ""
	}
	return id
}

// ListBatchKeys lists every object under the Hong Kong batch prefix.
func (r *ArchiveReader) ListBatchKeys(ctx context.Context) ([]string, error) {
	var keys []string
	var token *string
	for range maxListPages {
		out, err := r.client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
			Bucket: aws.String(r.bucket), Prefix: aws.String(hkArchivePrefix), ContinuationToken: token,
		})
		if err != nil {
			return nil, err
		}
		for _, o := range out.Contents {
			keys = append(keys, aws.ToString(o.Key))
		}
		if !aws.ToBool(out.IsTruncated) {
			return keys, nil
		}
		token = out.NextContinuationToken
		if token == nil {
			return nil, ErrBatch
		}
	}
	return nil, fmt.Errorf("listing exceeded %d pages: %w", maxListPages, ErrBatch)
}

// Fetch reads one batch with S3's stored full-object SHA-256 and requires the
// bytes to match it; the receiver uploaded every batch with that checksum.
func (r *ArchiveReader) Fetch(ctx context.Context, key string) ([]byte, string, error) {
	if batchIDFromKey(key) == "" {
		return nil, "", ErrBatch
	}
	obj, err := r.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(r.bucket), Key: aws.String(key), ChecksumMode: types.ChecksumModeEnabled,
	})
	if err != nil {
		return nil, "", err
	}
	if obj == nil || obj.Body == nil {
		return nil, "", ErrBatch
	}
	defer obj.Body.Close()
	body, err := io.ReadAll(io.LimitReader(obj.Body, MaxBatchBytes+1))
	if err != nil {
		return nil, "", err
	}
	sum := sha256.Sum256(body)
	if len(body) == 0 || len(body) > MaxBatchBytes || aws.ToString(obj.ChecksumSHA256) != base64.StdEncoding.EncodeToString(sum[:]) {
		return nil, "", fmt.Errorf("batch %s: %w", key, ErrConflict)
	}
	return body, hashBytes(body), nil
}

// ImportedBatchIDs returns the batch IDs already committed for a site.
func (s *SQLiteStore) ImportedBatchIDs(ctx context.Context, site string) (map[string]bool, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT batch_id FROM site_usage_imports WHERE site_id=?", site)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	done := map[string]bool{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		done[id] = true
	}
	return done, rows.Err()
}

// SyncReport summarizes one scan. Failed batches stay unimported and are
// retried on the next scan; nothing is skipped silently.
type SyncReport struct {
	Listed, New, Imported, Duplicate, Smoke, Failed, Foreign int
	FirstError                                               string
}

// SyncFromArchive imports every listed batch not yet committed. Batches are
// independent (dedupe is per source_log_id), so order does not matter and one
// bad batch does not block the others.
func SyncFromArchive(ctx context.Context, r *ArchiveReader, s *SQLiteStore) (SyncReport, error) {
	var rep SyncReport
	keys, err := r.ListBatchKeys(ctx)
	if err != nil {
		return rep, fmt.Errorf("list batches: %w", err)
	}
	done, err := s.ImportedBatchIDs(ctx, HongKongSite)
	if err != nil {
		return rep, err
	}
	rep.Listed = len(keys)
	for _, key := range keys {
		id := batchIDFromKey(key)
		switch {
		case id == "":
			rep.Foreign++
			continue
		case done[id]:
			continue
		}
		rep.New++
		if err := ctx.Err(); err != nil {
			return rep, err
		}
		rc, err := importOne(ctx, r, s, key)
		if err != nil {
			rep.Failed++
			if rep.FirstError == "" {
				rep.FirstError = clipError(err.Error())
			}
			continue
		}
		rep.Imported += rc.Imported
		rep.Duplicate += rc.Duplicate
		rep.Smoke += rc.SmokeExcluded
	}
	if rep.Failed > 0 || rep.Foreign > 0 {
		return rep, fmt.Errorf("%d batches failed, %d unexpected objects: %s", rep.Failed, rep.Foreign, rep.FirstError)
	}
	return rep, nil
}

func importOne(ctx context.Context, r *ArchiveReader, s *SQLiteStore, key string) (ImportReceipt, error) {
	body, digest, err := r.Fetch(ctx, key)
	if err != nil {
		return ImportReceipt{}, err
	}
	return s.ImportArchive(ctx, key, digest, body)
}

func clipError(s string) string {
	if len(s) > 300 {
		s = s[:300]
	}
	return strings.ToValidUTF8(s, "")
}

// SyncState is what the page shows: when the last scan ran, when one last
// completed without failures, and the newest imported record time.
type SyncState struct {
	LastAttemptAt, LastSuccessAt, NewestRecordAt int64
	LastError                                    string
	PendingFailures, Excluded                    int
}

// RecordSync stores the outcome of one scan. A failed scan keeps the
// previous success time so stale data is visible as stale.
func (s *SQLiteStore) RecordSync(ctx context.Context, site string, at int64, rep SyncReport, syncErr error) error {
	msg, success := "", at
	if syncErr != nil {
		msg, success = clipError(syncErr.Error()), 0
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO site_usage_sync VALUES (?,?,?,?,?)
ON CONFLICT (site_id) DO UPDATE SET last_attempt_at=excluded.last_attempt_at,
last_success_at=CASE WHEN excluded.last_success_at > 0 THEN excluded.last_success_at ELSE site_usage_sync.last_success_at END,
last_error=excluded.last_error, pending_failures=excluded.pending_failures`, site, at, success, msg, rep.Failed+rep.Foreign)
	return err
}

// ReadSync returns the stored state; a store that never synced is zero.
func (s *SQLiteStore) ReadSync(ctx context.Context, site string) (SyncState, error) {
	var st SyncState
	err := s.db.QueryRowContext(ctx, `SELECT last_attempt_at, last_success_at, last_error, pending_failures
FROM site_usage_sync WHERE site_id=?`, site).Scan(&st.LastAttemptAt, &st.LastSuccessAt, &st.LastError, &st.PendingFailures)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return st, err
	}
	var newest sql.NullInt64
	if err := s.db.QueryRowContext(ctx, "SELECT MAX(created_at) FROM site_usage_events WHERE site_id=?", site).Scan(&newest); err != nil {
		return st, err
	}
	st.NewestRecordAt = newest.Int64
	st.Excluded, err = s.ExcludedCount(ctx, site)
	return st, err
}
