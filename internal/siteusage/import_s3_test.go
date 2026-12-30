package siteusage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"io"
	"sort"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// fakeBucket lists in key order with a small page size and returns the
// stored checksum only when ChecksumMode is enabled, like S3.
type fakeBucket struct {
	objects  map[string][]byte
	checksum map[string]string
	pageSize int
	listErr  error
	lists    int
}

func newFakeBucket() *fakeBucket {
	return &fakeBucket{objects: map[string][]byte{}, checksum: map[string]string{}, pageSize: 2}
}

func (f *fakeBucket) put(key string, body []byte) {
	sum := sha256.Sum256(body)
	f.objects[key], f.checksum[key] = body, base64.StdEncoding.EncodeToString(sum[:])
}

func (f *fakeBucket) ListObjectsV2(_ context.Context, in *s3.ListObjectsV2Input, _ ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
	f.lists++
	if f.listErr != nil {
		return nil, f.listErr
	}
	var keys []string
	for k := range f.objects {
		if strings.HasPrefix(k, aws.ToString(in.Prefix)) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	start := 0
	if in.ContinuationToken != nil {
		start = sort.SearchStrings(keys, *in.ContinuationToken)
	} else if in.StartAfter != nil {
		start = sort.Search(len(keys), func(i int) bool { return keys[i] > *in.StartAfter })
	}
	end := min(start+f.pageSize, len(keys))
	out := &s3.ListObjectsV2Output{IsTruncated: aws.Bool(end < len(keys))}
	for _, k := range keys[start:end] {
		out.Contents = append(out.Contents, types.Object{Key: aws.String(k)})
	}
	if end < len(keys) {
		out.NextContinuationToken = aws.String(keys[end])
	}
	return out, nil
}

func (f *fakeBucket) GetObject(_ context.Context, in *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	key := aws.ToString(in.Key)
	body, ok := f.objects[key]
	if !ok {
		return nil, errors.New("no such key")
	}
	out := &s3.GetObjectOutput{Body: io.NopCloser(bytes.NewReader(body))}
	if in.ChecksumMode == types.ChecksumModeEnabled {
		out.ChecksumSHA256 = aws.String(f.checksum[key])
	}
	return out, nil
}

func syncFixture(t *testing.T) (*fakeBucket, *ArchiveReader, *SQLiteStore) {
	t.Helper()
	bucket := newFakeBucket()
	for _, a := range []archive{
		archiveFor(t, "a", "b", event(map[string]any{"source_log_id": 1})),
		archiveFor(t, "b", "c", event(map[string]any{"source_log_id": 2}), Envelope{"smoke", fixture(map[string]any{"record_kind": "smoke"})}),
		archiveFor(t, "c", "d", event(map[string]any{"source_log_id": 2})), // a replayed record in a later batch
	} {
		bucket.put(a.key, a.body)
	}
	r, err := NewArchiveReader(bucket, "fixture-bucket")
	if err != nil {
		t.Fatal(err)
	}
	return bucket, r, openTestStore(t, ":memory:")
}

func TestSyncImportsEveryNewBatchOnceAcrossPages(t *testing.T) {
	bucket, r, s := syncFixture(t)
	rep, err := SyncFromArchive(t.Context(), r, s)
	if err != nil || rep.Listed != 3 || rep.New != 3 || rep.Imported != 2 || rep.Duplicate != 1 || rep.Smoke != 1 || bucket.lists != 2 {
		t.Fatalf("first sync %+v %v lists=%d", rep, err, bucket.lists)
	}
	assertStoreCounts(t, s, 2, 3)
	rep, err = SyncFromArchive(t.Context(), r, s)
	if err != nil || rep.New != 0 || rep.Imported != 0 {
		t.Fatalf("second sync reimported: %+v %v", rep, err)
	}
	assertStoreCounts(t, s, 2, 3)
}

func TestSyncSkipsCorruptOrForeignObjectsButImportsTheRest(t *testing.T) {
	bucket, r, s := syncFixture(t)
	var corrupt string
	for k := range bucket.objects {
		corrupt = k
		break
	}
	bucket.checksum[corrupt] = base64.StdEncoding.EncodeToString(make([]byte, 32))
	bucket.put(hkArchivePrefix+"notes.txt", []byte("x"))
	rep, err := SyncFromArchive(t.Context(), r, s)
	if err == nil || rep.Failed != 1 || rep.Foreign != 1 || !strings.Contains(rep.FirstError, corrupt) {
		t.Fatalf("corruption not reported: %+v %v", rep, err)
	}
	var imports int
	if e := s.db.QueryRowContext(t.Context(), "SELECT count(*) FROM site_usage_imports").Scan(&imports); e != nil || imports != 2 {
		t.Fatalf("other batches not imported: %d %v", imports, e)
	}
	if err := s.RecordSync(t.Context(), HongKongSite, 100, rep, err); err != nil {
		t.Fatal(err)
	}
	st, e := s.ReadSync(t.Context(), HongKongSite)
	if e != nil || st.LastAttemptAt != 100 || st.LastSuccessAt != 0 || st.PendingFailures != 2 || st.LastError == "" || st.NewestRecordAt == 0 {
		t.Fatalf("state after failure: %+v %v", st, e)
	}
	bucket.put(corrupt, bucket.objects[corrupt])
	delete(bucket.objects, hkArchivePrefix+"notes.txt")
	rep, err = SyncFromArchive(t.Context(), r, s)
	if err != nil || rep.New != 1 {
		t.Fatalf("retry did not pick up the fixed batch: %+v %v", rep, err)
	}
	_ = s.RecordSync(t.Context(), HongKongSite, 200, rep, err)
	_ = s.RecordSync(t.Context(), HongKongSite, 300, SyncReport{}, errors.New("list failed"))
	st, _ = s.ReadSync(t.Context(), HongKongSite)
	if st.LastAttemptAt != 300 || st.LastSuccessAt != 200 || st.LastError != "list failed" {
		t.Fatalf("a failed scan must keep the previous success: %+v", st)
	}
}

func TestSyncListingFailureImportsNothing(t *testing.T) {
	bucket, r, s := syncFixture(t)
	bucket.listErr = errors.New("synthetic list failure")
	if _, err := SyncFromArchive(t.Context(), r, s); err == nil || !strings.HasPrefix(err.Error(), "list batches") {
		t.Fatal("listing failure hidden", err)
	}
	assertStoreCounts(t, s, 0, 0)
	if _, _, err := r.Fetch(t.Context(), "site-usage/v1/other/batch.json"); !errors.Is(err, ErrBatch) {
		t.Fatal("fetch outside the prefix", err)
	}
	if st, err := s.ReadSync(t.Context(), HongKongSite); err != nil || st != (SyncState{}) {
		t.Fatalf("never-synced store not zero: %+v %v", st, err)
	}
}
