//go:build awsacceptance

// Real-AWS acceptance, run by hand only:
//
//	SITE_USAGE_ACCEPT_BUCKET=<bucket> SITE_USAGE_ACCEPT_TABLE=<table> \
//	  go test -tags awsacceptance -run TestAWSAcceptance -count=1 .
//
// It uses synthetic usage records, an isolated S3 prefix (acceptance/...,
// outside the lifecycle and outside Monitor's import prefix) and an isolated
// cursor item (project "acceptance-<date>"). The production cursor and
// prefix are never read or written. Everything it creates is deleted.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	_ "github.com/glebarez/go-sqlite"

	"github.com/yl0711-coder/newapi-monitor/cmd/siteusagereceiver/internal/dynamocursor"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

// prefixed moves every key under an isolated prefix and hides it again on
// listing, so the production code paths run unchanged.
type prefixed struct {
	c      *s3.Client
	prefix string
}

func (p prefixed) PutObject(ctx context.Context, in *s3.PutObjectInput, o ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	cp := *in
	cp.Key = aws.String(p.prefix + aws.ToString(in.Key))
	return p.c.PutObject(ctx, &cp, o...)
}

func (p prefixed) GetObject(ctx context.Context, in *s3.GetObjectInput, o ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	cp := *in
	cp.Key = aws.String(p.prefix + aws.ToString(in.Key))
	return p.c.GetObject(ctx, &cp, o...)
}

func (p prefixed) ListObjectsV2(ctx context.Context, in *s3.ListObjectsV2Input, o ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
	cp := *in
	cp.Prefix = aws.String(p.prefix + aws.ToString(in.Prefix))
	out, err := p.c.ListObjectsV2(ctx, &cp, o...)
	if err != nil {
		return nil, err
	}
	for i := range out.Contents {
		out.Contents[i].Key = aws.String(strings.TrimPrefix(aws.ToString(out.Contents[i].Key), p.prefix))
	}
	return out, nil
}

type onePage struct{ page siteusage.Page }

func (s onePage) PullPage(_ context.Context, _ siteusage.Binding, cursor string, _ int) (siteusage.Page, error) {
	if cursor == "acc-0" {
		return s.page, nil
	}
	return siteusage.Page{NextCursor: cursor}, nil
}

func synthetic(id, quota int64) siteusage.Envelope {
	body, _ := json.Marshal(map[string]any{"schema_version": 1, "record_kind": "usage", "site_id": siteusage.HongKongSite,
		"source_log_id": id, "created_at": 1796572800 + 600, "event_type": "consume", "user_id": 7, "token_id": 3, "channel_id": 4,
		"channel_name": "acceptance", "group": "acceptance", "model": "acceptance-model", "request_id": "acceptance",
		"quota": quota, "prompt_tokens": 8, "completion_tokens": 2, "cache_read_tokens": nil, "cache_write_tokens": nil})
	return siteusage.Envelope{Kind: "usage", Body: body}
}

func countObjects(ctx context.Context, t *testing.T, c *s3.Client, bucket, prefix string) int {
	t.Helper()
	out, err := c.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String(prefix)})
	if err != nil {
		t.Fatal(err)
	}
	return len(out.Contents)
}

func TestAWSAcceptance(t *testing.T) {
	bucket, table := os.Getenv("SITE_USAGE_ACCEPT_BUCKET"), os.Getenv("SITE_USAGE_ACCEPT_TABLE")
	if bucket == "" || table == "" {
		t.Skip("set SITE_USAGE_ACCEPT_BUCKET and SITE_USAGE_ACCEPT_TABLE")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	cfg, err := awsconfig.LoadDefaultConfig(ctx)
	if err != nil {
		t.Fatal(err)
	}
	s3c, ddb := s3.NewFromConfig(cfg), dynamodb.NewFromConfig(cfg)
	stamp := time.Now().UTC().Format("20060102t150405")
	prefix := "acceptance/hk-usage-" + stamp + "/"
	b := siteusage.Binding{Site: siteusage.HongKongSite, Project: "acceptance-" + stamp[:8], Logstore: "hk-usage", ShardID: 0}
	itemKey := map[string]types.AttributeValue{"source": &types.AttributeValueMemberS{Value: b.Project + "/hk-usage/0"}}
	t.Cleanup(func() { cleanup(t, s3c, ddb, bucket, table, prefix, itemKey) })

	cursor, err := dynamocursor.New(ddb, table)
	if err != nil {
		t.Fatal(err)
	}
	if err := cursor.Seed(ctx, b, "acc-0"); err != nil {
		t.Fatal("seed isolated cursor:", err)
	}
	store := prefixed{s3c, prefix}
	archive, _ := siteusage.NewS3Archive(store, bucket)
	items := []siteusage.Envelope{synthetic(900000001, 8), synthetic(900000002, 12)}
	smoke, _ := json.Marshal(map[string]any{"schema_version": 1, "record_kind": "smoke", "site_id": siteusage.HongKongSite, "created_at": 1796572800})
	page := siteusage.Page{NextCursor: "acc-1", Records: append(items, siteusage.Envelope{Kind: "smoke", Body: smoke})}

	// 1. Normal receive: one object, cursor advanced once.
	res, err := siteusage.Receiver{Source: onePage{page}, Checkpoint: cursor, Archive: archive}.Step(ctx, b)
	if err != nil || res.Records != 2 || res.SmokeExcluded != 1 {
		t.Fatalf("receive: %+v %v", res, err)
	}
	// 2. Replay the same batch from the same old cursor (generation 0): real
	// S3 create-only rejects the rewrite, the stored bytes verify, and the
	// real DynamoDB condition accepts only this exact replay.
	batch, err := siteusage.Prepare(b, "acc-0", "acc-1", page.Records)
	if err != nil {
		t.Fatal(err)
	}
	id, err := siteusage.Receive(ctx, archive, cursor, 0, batch)
	if err != nil || id != res.BatchID {
		t.Fatalf("replay from old cursor: %s %v", id, err)
	}
	// 3. Same cursors, different content: must be refused, nothing changes.
	altered, _ := siteusage.Prepare(b, "acc-0", "acc-1", []siteusage.Envelope{synthetic(900000001, 9999), items[1]})
	if _, err := siteusage.Receive(ctx, archive, cursor, 0, altered); err == nil {
		t.Fatal("conflicting replay accepted")
	}
	if n := countObjects(ctx, t, s3c, bucket, prefix); n != 1 {
		t.Fatalf("want exactly one archived object, got %d", n)
	}
	st, err := cursor.Read(ctx, b)
	if err != nil || st.Cursor != "acc-1" || st.Generation != 1 {
		t.Fatalf("isolated cursor after replays: %+v %v", st, err)
	}
	// 4. Import into a throwaway SQLite twice; totals must not grow.
	assertImport(t, ctx, prefixed{s3c, prefix}, bucket)
}

func assertImport(t *testing.T, ctx context.Context, client prefixed, bucket string) {
	t.Helper()
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "hk.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	store, err := siteusage.OpenSQLite(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	reader, _ := siteusage.NewArchiveReader(client, bucket)
	for round := 1; round <= 2; round++ {
		rep, err := siteusage.SyncFromArchive(ctx, reader, store)
		if err != nil {
			t.Fatalf("import round %d: %+v %v", round, rep, err)
		}
		u, err := store.ReadUsageWindow(ctx, siteusage.HongKongSite, 1796572800, 1796572800+3600)
		if err != nil || u.ConsumptionCount != 2 || u.ConsumeQuota != 20 || u.PromptTokens != 16 || u.CompletionTokens != 4 || u.CacheReadKnown != 0 {
			t.Fatalf("round %d totals: %+v %v", round, u.MinuteCounters, err)
		}
		t.Logf("import round %d: new_batches=%d imported=%d requests=%d quota=%d", round, rep.New, rep.Imported, u.ConsumptionCount, u.ConsumeQuota)
	}
}

func cleanup(t *testing.T, s3c *s3.Client, ddb *dynamodb.Client, bucket, table, prefix string, key map[string]types.AttributeValue) {
	ctx := context.Background()
	out, err := s3c.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String(prefix)})
	if err == nil {
		for _, o := range out.Contents {
			if !strings.HasPrefix(aws.ToString(o.Key), "acceptance/") {
				t.Errorf("refusing to delete %s", aws.ToString(o.Key))
				continue
			}
			if _, err := s3c.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: o.Key}); err != nil {
				t.Errorf("cleanup object: %v", err)
			}
		}
	}
	if _, err := ddb.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: aws.String(table), Key: key}); err != nil && !errors.Is(err, context.Canceled) {
		t.Errorf("cleanup cursor item: %v", err)
	}
	if n := countObjects(ctx, t, s3c, bucket, prefix); n != 0 {
		t.Errorf("%d acceptance objects left", n)
	}
	t.Logf("cleaned up %s and the isolated cursor item", prefix)
}
