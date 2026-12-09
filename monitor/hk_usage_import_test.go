package monitor

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

// hkFakeBucket holds batches exactly as the receiver uploads them.
type hkFakeBucket struct {
	objects map[string][]byte
	listErr error
}

func (b *hkFakeBucket) PutVerified(_ context.Context, key string, body []byte, _ string) error {
	b.objects[key] = body
	return nil
}

func (b *hkFakeBucket) ListObjectsV2(_ context.Context, in *s3.ListObjectsV2Input, _ ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
	if b.listErr != nil {
		return nil, b.listErr
	}
	out := &s3.ListObjectsV2Output{IsTruncated: aws.Bool(false)}
	for k := range b.objects {
		if strings.HasPrefix(k, aws.ToString(in.Prefix)) {
			out.Contents = append(out.Contents, types.Object{Key: aws.String(k)})
		}
	}
	return out, nil
}

func (b *hkFakeBucket) GetObject(_ context.Context, in *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	body := b.objects[aws.ToString(in.Key)]
	sum := sha256.Sum256(body)
	return &s3.GetObjectOutput{Body: io.NopCloser(bytes.NewReader(body)), ChecksumSHA256: aws.String(base64.StdEncoding.EncodeToString(sum[:]))}, nil
}

type hkNoCursor struct{}

func (hkNoCursor) Advance(context.Context, siteusage.Binding, uint64, string, string, string) error {
	return nil
}

// hkReceive stores one batch through the receiver's own archive path.
func hkReceive(t *testing.T, b *hkFakeBucket, from, to string, createdAt int64, ids ...int64) {
	t.Helper()
	var items []siteusage.Envelope
	for _, id := range ids {
		body, _ := json.Marshal(map[string]any{"schema_version": 1, "record_kind": "usage", "site_id": siteusage.HongKongSite,
			"source_log_id": id, "created_at": createdAt, "event_type": "consume", "user_id": 7, "token_id": 3, "channel_id": 4,
			"channel_name": "c", "group": "g", "model": "m", "request_id": "r", "quota": 8, "prompt_tokens": 8,
			"completion_tokens": 2, "cache_read_tokens": nil, "cache_write_tokens": nil})
		items = append(items, siteusage.Envelope{Kind: "usage", Body: body})
	}
	binding := siteusage.Binding{Site: siteusage.HongKongSite, Project: "example-hk-project", Logstore: "hk-usage"}
	batch, err := siteusage.Prepare(binding, from, to, items)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := siteusage.Receive(t.Context(), b, hkNoCursor{}, 0, batch); err != nil {
		t.Fatal(err)
	}
}

func TestHKImportConfigNeedsStoreAndBucket(t *testing.T) {
	env := map[string]string{"MONITOR_HK_USAGE_DB": "/data/hk.db", "MONITOR_HK_USAGE_S3_BUCKET": "example-bucket", "MONITOR_HK_USAGE_IMPORT_SECONDS": "30"}
	get := func(k string) string { return env[k] }
	c, ok := loadHKImportConfig(get, "us-west-2")
	if !ok || c.interval != 5*time.Minute {
		t.Fatalf("config %+v %v", c, ok)
	}
	env["MONITOR_HK_USAGE_IMPORT_SECONDS"] = "600"
	if c, _ := loadHKImportConfig(get, "us-west-2"); c.interval != 10*time.Minute {
		t.Fatalf("interval %v", c.interval)
	}
	env["MONITOR_HK_USAGE_S3_BUCKET"] = ""
	if _, ok := loadHKImportConfig(get, "us-west-2"); ok {
		t.Fatal("import enabled without a bucket")
	}
}

func TestHKImportTurnFillsTheStoreAndThePageShowsFreshness(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hk.db")
	db, store, err := openHKUsageWriter(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	now := time.Date(2026, 12, 10, 4, 30, 0, 0, time.UTC)
	created := now.Add(-2 * time.Hour).Unix()
	bucket := &hkFakeBucket{objects: map[string][]byte{}}
	hkReceive(t, bucket, "a", "b", created, 1, 2)
	hkReceive(t, bucket, "b", "c", created, 2, 3)
	reader, err := siteusage.NewArchiveReader(bucket, "example-bucket")
	if err != nil {
		t.Fatal(err)
	}
	if err := hkImportTurn(t.Context(), reader, store); err != nil {
		t.Fatal(err)
	}
	if err := hkImportTurn(t.Context(), reader, store); err != nil {
		t.Fatal("replayed turn failed", err)
	}
	page, err := buildHKUsagePage(t.Context(), hkViewConfig{path: path}, "2026-12-10", "none", now)
	if err != nil || page.Today.Requests != "3" {
		t.Fatalf("page after import: %+v %v", page.Today, err)
	}
	if !strings.Contains(page.Sync, "最近成功同步") || !strings.Contains(page.Sync, "12-10 10:30") {
		t.Fatalf("sync line missing or newest record time wrong: %q", page.Sync)
	}
	bucket.listErr = errors.New("synthetic list failure")
	if err := hkImportTurn(t.Context(), reader, store); err == nil {
		t.Fatal("list failure hidden")
	}
	st, _ := store.ReadSync(t.Context(), siteusage.HongKongSite)
	if st.LastSuccessAt == 0 || st.LastError == "" {
		t.Fatalf("failure should keep the last success and show the error: %+v", st)
	}
}

func TestHKSyncLineFlagsStaleAndNeverSynced(t *testing.T) {
	now := time.Unix(10_000, 0)
	if line, warn := hkSyncLine(siteusage.SyncState{}, now); !warn || !strings.Contains(line, "尚未") {
		t.Fatalf("never synced: %q", line)
	}
	fresh := siteusage.SyncState{LastAttemptAt: 9_900, LastSuccessAt: 9_900, NewestRecordAt: 9_000}
	if line, warn := hkSyncLine(fresh, now); warn || strings.Contains(line, "可能") {
		t.Fatalf("fresh flagged: %q", line)
	}
	stale := fresh
	stale.LastSuccessAt = 10_000 - int64(hkSyncStale/time.Second) - 1
	if _, warn := hkSyncLine(stale, now); !warn {
		t.Fatal("stale not flagged")
	}
	failed := fresh
	failed.LastError, failed.PendingFailures = "batch x: conflict", 1
	if line, warn := hkSyncLine(failed, now); !warn || !strings.Contains(line, "1 项未完成") {
		t.Fatalf("failure not shown: %q", line)
	}
}

func TestHKImportLoopBacksOffAndStops(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	calls := 0
	done := make(chan struct{})
	go func() {
		hkImportLoop(ctx, time.Hour, func(context.Context) error {
			calls++
			cancel()
			return errors.New("fail")
		})
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("loop did not stop on cancel")
	}
	if calls != 1 {
		t.Fatalf("first turn should run immediately once, got %d", calls)
	}
}

func TestHKExcludedListParsingFailsClosed(t *testing.T) {
	got, ok := parseHKExcluded(" 99:内部验收样单 , 7:测试 ,")
	if !ok || len(got) != 2 || got[0].id != 99 || got[0].reason != "内部验收样单" || got[1].id != 7 {
		t.Fatalf("parsed %+v %v", got, ok)
	}
	for _, bad := range []string{"99", "x:reason", "0:reason", "99: "} {
		if _, ok := parseHKExcluded(bad); ok {
			t.Fatalf("%q accepted", bad)
		}
	}
	env := map[string]string{"MONITOR_HK_USAGE_DB": "/data/hk.db", "MONITOR_HK_USAGE_S3_BUCKET": "b", "MONITOR_HK_USAGE_EXCLUDED": "99"}
	if _, ok := loadHKImportConfig(func(k string) string { return env[k] }, "us-west-2"); ok {
		t.Fatal("import started with a malformed exclusion list")
	}
}

func TestHKExclusionAppliesBeforeImportAndShowsOnPage(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hk.db")
	db, store, err := openHKUsageWriter(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	now := time.Date(2026, 12, 10, 4, 30, 0, 0, time.UTC)
	bucket := &hkFakeBucket{objects: map[string][]byte{}}
	hkReceive(t, bucket, "a", "b", now.Add(-2*time.Hour).Unix(), 99, 100)
	reader, _ := siteusage.NewArchiveReader(bucket, "example-bucket")
	if err := applyHKExclusions(t.Context(), store, []hkExcluded{{99, "内部验收样单"}}); err != nil {
		t.Fatal(err)
	}
	if err := hkImportTurn(t.Context(), reader, store); err != nil {
		t.Fatal(err)
	}
	page, err := buildHKUsagePage(t.Context(), hkViewConfig{path: path}, "2026-12-10", "none", now)
	if err != nil || page.Today.Requests != "1" || !strings.Contains(page.Sync, "已排除内部记录 1 条") {
		t.Fatalf("exclusion not applied: requests=%s sync=%q %v", page.Today.Requests, page.Sync, err)
	}
}
