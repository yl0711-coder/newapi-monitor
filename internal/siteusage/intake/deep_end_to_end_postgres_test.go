//go:build siteusage_pgtest

package intake

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/archiveio"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/wirev1"
	"strings"
	"testing"
	"time"
)

type deepRealTags struct{ *memoryS3 }

func (m deepRealTags) tag(k string) string { return fmt.Sprintf("\"%x\"", sha256.Sum256(m.objects[k])) }
func (m deepRealTags) ListObjectsV2(ctx context.Context, in *s3.ListObjectsV2Input, o ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
	page, e := m.memoryS3.ListObjectsV2(ctx, in, o...)
	if e != nil {
		return nil, e
	}
	for i, v := range page.Contents {
		page.Contents[i].ETag = aws.String(m.tag(*v.Key))
	}
	return page, nil
}
func (m deepRealTags) GetObject(ctx context.Context, in *s3.GetObjectInput, o ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	if aws.ToString(in.IfMatch) != m.tag(*in.Key) {
		return nil, errors.New("stale tag")
	}
	in.IfMatch = aws.String("tag")
	v, e := m.memoryS3.GetObject(ctx, in, o...)
	if e != nil {
		return nil, e
	}
	v.ETag = aws.String(m.tag(*in.Key))
	return v, nil
}
func TestPGDepthEndToEnd(t *testing.T) {
	for _, mode := range []string{"changed_user_hour", "duplicate_original", "smoke", "repeat", "other_key", "same_batch_internal", "restore_receipted"} {
		t.Run(mode, func(t *testing.T) {
			db, w, l, tr := intakePG(t)
			ctx := t.Context()
			first, base := syntheticObject(t, tr, 1)
			second, b2 := syntheticObject(t, tr, 2)
			a := deepRealTags{&memoryS3{objects: map[string][]byte{first: base}, at: time.Unix(1797732000, 0)}}
			run := func() (Result, error) {
				rd, e := archiveio.NewReader(a, tr, time.Second)
				pgOK(t, e)
				b := budget()
				b.Round = 6 * time.Second
				b.Pending = 3 * time.Second
				b.Discovery = time.Second
				b.Audit = time.Second
				r, e := New(w, rd, tr, b)
				pgOK(t, e)
				return r.Run(ctx, l)
			}
			x, e := run()
			pgOK(t, e)
			if x.Inserted != 1 {
				t.Fatal(x)
			}
			var b wirev1.Batch
			pgOK(t, json.Unmarshal(b2, &b))
			delete(a.objects, first)
			if mode == "restore_receipted" {
				second = first
				pgOK(t, json.Unmarshal(base, &b))
			}
			b.Records[0].SourceLogID = 1
			b.Records[0].Quota = 31
			if mode == "same_batch_internal" {
				b.Records[0].SourceLogID = 2
				b.Records = append(b.Records, b.Records[0])
				b.Records[1].Quota = 32
			}
			a.objects[second], e = json.Marshal(b)
			pgOK(t, e)
			a.at = a.at.Add(time.Second)
			x, e = run()
			if x.Quarantined != 1 || !errors.Is(e, ErrIncomplete) {
				t.Fatal(x, e)
			}
			pgOK(t, w.Release(ctx, l))
			l, e = w.Acquire(ctx, "independent-new-term", time.Minute)
			pgOK(t, e)
			switch mode {
			case "changed_user_hour", "same_batch_internal":
				b.Records = b.Records[:1]
				b.Records[0].UserID = 77
				b.Records[0].SourceLogID = 3
				b.Records[0].Quota = 1234
				b.Records[0].CreatedAt += 86400
			case "duplicate_original", "restore_receipted":
				b.Records[0].Quota = 30
			case "smoke":
				b.Records = []wirev1.Record{}
				b.SmokeExcluded = 1
			case "other_key":
				delete(a.objects, second)
				second = first
				pgOK(t, json.Unmarshal(base, &b))
			}
			a.objects[second], e = json.Marshal(b)
			pgOK(t, e)
			a.at = a.at.Add(time.Second)
			x, e = run()
			var report string
			pgOK(t, db.QueryRow(`select concat('quota=',(select sum(quota) from site_usage.events),',unblocked_new=',(select count(*) from site_usage.hour_state where blocked_reason is null and hour_start>=1797732000+86400),',users77=',(select count(*) from site_usage.accounts where user_id=77),',quarantined=',(select count(*) from site_usage.ingest_jobs where state='quarantined'))`).Scan(&report))
			t.Log(mode, x, e, reviewState(t, db), report)
			if mode == "restore_receipted" || mode == "other_key" {
				if e != nil || x.Replayed != 1 || x.Inserted != 0 {
					t.Fatal("legitimate replay failed")
				}
				return
			}
			if x.Quarantined != 1 || x.Imported != 0 || !strings.Contains(reviewState(t, db), "receipts=1") {
				t.Error("same key accepted after a verified unresolved conflict")
			}
		})
	}
}
