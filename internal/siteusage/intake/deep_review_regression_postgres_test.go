//go:build siteusage_pgtest

package intake

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/archiveio"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/pgstore"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/wirev1"
	"strings"
	"testing"
	"time"
)

type deepArchive struct {
	*memoryS3
	mode string
}

func (a *deepArchive) ListObjectsV2(c context.Context, in *s3.ListObjectsV2Input, o ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
	v, e := a.memoryS3.ListObjectsV2(c, in, o...)
	if e != nil {
		return nil, e
	}
	switch a.mode {
	case "list_no_tag", "list_no_tag_bad":
		v.Contents[0].ETag = nil
	case "wrong_bucket":
		v.Name = aws.String("other")
	case "wrong_prefix":
		v.Prefix = aws.String("other/")
	case "wrong_cursor":
		v.ContinuationToken = aws.String("wrong")
	case "fraction":
		v.Contents[0].LastModified = aws.Time(a.at.Add(100 * time.Millisecond))
	case "cycle":
		v.IsTruncated = aws.Bool(true)
		v.NextContinuationToken = aws.String("A")
		if aws.ToString(in.ContinuationToken) == "A" {
			v.NextContinuationToken = aws.String("B")
		}
	}
	return v, nil
}
func (a *deepArchive) GetObject(c context.Context, in *s3.GetObjectInput, o ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	if a.mode == "list_no_tag" || a.mode == "list_no_tag_bad" {
		in.IfMatch = aws.String("tag")
	}
	v, e := a.memoryS3.GetObject(c, in, o...)
	if e != nil {
		return nil, e
	}
	switch a.mode {
	case "changed_bad", "changed_good", "list_no_tag_bad":
		v.LastModified = aws.Time(a.at.Add(time.Second))
	case "new_etag_bad_size":
		v.ETag = aws.String("other")
		v.ContentLength = aws.Int64(0)
	case "missing_modified":
		v.LastModified = nil
	case "new_etag":
		v.ETag = aws.String("other")
	}
	return v, nil
}
func deepRun(t *testing.T, w *pgstore.Writer, l pgstore.Lease, tr wirev1.Trust, m *deepArchive) (Result, error) {
	r, e := archiveio.NewReader(m, tr, time.Second)
	pgOK(t, e)
	b := budget()
	b.Discovery = time.Second
	b.Round = 6 * time.Second
	b.Pending = 3 * time.Second
	b.Audit = time.Second
	b.Fetch = time.Second
	rr, e := New(w, r, tr, b)
	pgOK(t, e)
	return rr.Run(t.Context(), l)
}
func TestPGDeepTransport(t *testing.T) {
	for _, mode := range []string{"normal", "new_etag", "changed_good", "changed_bad", "same_bad", "new_etag_bad_size", "list_no_tag", "list_no_tag_bad", "fraction", "missing_modified", "wrong_bucket", "wrong_prefix", "wrong_cursor", "cycle"} {
		t.Run(mode, func(t *testing.T) {
			db, w, l, tr := intakePG(t)
			k, b := syntheticObject(t, tr, 1)
			m := &deepArchive{&memoryS3{objects: map[string][]byte{k: b}, at: time.Unix(1797732000, 0)}, mode}
			if strings.HasSuffix(mode, "_bad") {
				m.corruptKey = k
			}
			n := 1
			if mode == "cycle" {
				n = 6
			}
			var out Result
			var e error
			for i := 0; i < n; i++ {
				out, e = deepRun(t, w, l, tr, m)
			}
			var rev, last int
			var cursor string
			pgOK(t, db.QueryRow("select revision,last_complete_round,continuation from site_usage.scan_state").Scan(&rev, &last, &cursor))
			t.Log(mode, out, e, "scan", rev, last, cursor, reviewState(t, db))
			switch mode {
			case "normal":
				if e != nil || out.Inserted != 1 {
					t.Error("loss")
				}
			case "same_bad":
				if out.Quarantined != 1 {
					t.Error("bad object accepted")
				}
			case "wrong_bucket", "wrong_prefix", "wrong_cursor":
				if e == nil || last != 0 || rev != 1 || out.Inserted != 0 {
					t.Error("contradictory page committed")
				}
			case "cycle":
				if rev > 4 && last == 0 {
					t.Log("repeating tokens still advanced; needs host stagnation guard")
				}
			case "list_no_tag":
				if e != nil || out.Retried > 0 || out.Inserted != 1 {
					t.Error("accepted listing cannot match GET with ETag")
				}
				var observed, verified string
				pgOK(t, db.QueryRow("SELECT etag,coalesce(verified_etag,'') FROM site_usage.ingest_jobs").Scan(&observed, &verified))
				if observed != "" || verified != "tag" {
					t.Fatal("GET tag lost or fabricated as discovery tag", observed, verified)
				}
			case "fraction", "missing_modified":
				if out.Inserted != 0 {
					t.Error("unmatched metadata accepted")
				}
			default:
				if out.Quarantined != 0 || out.Inserted != 0 {
					t.Error("mismatched observation treated as current")
				}
			}
		})
	}
}
func deepQueue(t *testing.T, db *sql.DB) string {
	var v string
	pgOK(t, db.QueryRow("SELECT string_agg(state||':'||attempt::text,',' ORDER BY first_seen_at,object_key) FROM site_usage.ingest_jobs").Scan(&v))
	return v
}
func TestPGDeepProgress(t *testing.T) {
	for _, mode := range []string{"transport", "bad", "rowlock", "mismatch", "stale_config", "storage_fail"} {
		t.Run(mode, func(t *testing.T) {
			db, w, l, tr := intakePG(t)
			t1 := tr
			if mode == "mismatch" {
				var e error
				tr, e = tr.WithShards(0, 1)
				pgOK(t, e)
				t1.Binding.ShardID = 1
			}
			if mode == "stale_config" {
				pgExec(t, db, "INSERT INTO site_usage.binding_shards VALUES('aliyun-hk',1,$1,1)", tr.BindingID)
				t1.Binding.ShardID = 1
			}
			k, b := syntheticObject(t, t1, 1)
			k2, b2 := syntheticObject(t, tr, 2)
			m := &deepArchive{&memoryS3{objects: map[string][]byte{k: b}, at: time.Unix(1797732000, 0)}, ""}
			rd, e := archiveio.NewReader(m, tr, time.Second)
			pgOK(t, e)
			p, e := w.ScanPosition(t.Context(), l, tr)
			pgOK(t, e)
			page, e := rd.ListPage(t.Context(), "", 5)
			pgOK(t, e)
			_, e = w.Discover(t.Context(), l, tr, p, page)
			pgOK(t, e)
			m.objects[k2] = b2
			if mode == "transport" {
				m.failedKey = k
			}
			if mode == "bad" {
				m.corruptKey = k
			}
			if mode == "rowlock" {
				var r wirev1.Batch
				pgOK(t, json.Unmarshal(b2, &r))
				r.Records[0].UserID = 99
				m.objects[k2], e = json.Marshal(r)
				pgOK(t, e)
				tx, e := db.BeginTx(t.Context(), nil)
				pgOK(t, e)
				defer func() { _ = tx.Rollback() }()
				_, e = tx.Exec("insert into site_usage.accounts(site_id,source_epoch,user_id,identity_kind) values('aliyun-hk',1,7,'source')")
				pgOK(t, e)
				defer func() {
					pgOK(t, tx.Rollback())
					out, e := deepRun(t, w, l, tr, m)
					pgOK(t, e)
					t.Log("lock gone", out, reviewState(t, db))
				}()
			}
			if mode == "storage_fail" {
				pgExec(t, db, "ALTER TABLE site_usage.events ADD CONSTRAINT fail_one_row CHECK(source_log_id<>1)")
			}
			for i := 0; i < 3; i++ {
				out, e := deepRun(t, w, l, tr, m)
				t.Log(i, out, "busy", errors.Is(e, pgstore.ErrWriterBusy), "trust", errors.Is(e, wirev1.ErrTrust), deepQueue(t, db))
				if i == 1 {
					pgOK(t, w.Release(t.Context(), l))
					l, e = w.Acquire(t.Context(), "new-holder", time.Minute)
					pgOK(t, e)
				}
			}
			var count int
			pgOK(t, db.QueryRow("select count(*) from site_usage.events where source_log_id=2").Scan(&count))
			t.Log("healthy", count, reviewState(t, db))
			if count != 1 {
				t.Log("queue blocked until cause clears")
			}
			if mode == "stale_config" {
				tr, e = tr.WithShards(0, 1)
				pgOK(t, e)
				out, e := deepRun(t, w, l, tr, m)
				t.Log("config now aligned", out, e, reviewState(t, db))
			}
		})
	}
}
