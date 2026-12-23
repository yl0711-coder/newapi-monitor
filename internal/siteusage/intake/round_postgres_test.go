//go:build siteusage_pgtest

package intake

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"os"
	"sort"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/archiveio"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/pgstore"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/wirev1"
)

// No socket or AWS SDK configuration is created: only the S3 transport is
// synthetic; Reader, verification, Runner, fenced low-privilege PG are real.
type memoryS3 struct {
	objects               map[string][]byte
	at                    time.Time
	failedKey, corruptKey string
	gets                  int
}

func (m *memoryS3) ListObjectsV2(_ context.Context, in *s3.ListObjectsV2Input, _ ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
	keys := make([]string, 0, len(m.objects))
	for k := range m.objects {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	if aws.ToInt32(in.MaxKeys) < int32(len(keys)) {
		return nil, errors.New("test page budget too small")
	}
	out := &s3.ListObjectsV2Output{IsTruncated: aws.Bool(false)}
	for _, k := range keys {
		out.Contents = append(out.Contents, types.Object{Key: aws.String(k), ETag: aws.String("tag"), Size: aws.Int64(int64(len(m.objects[k]))), LastModified: &m.at})
	}
	return out, nil
}
func (m *memoryS3) GetObject(_ context.Context, in *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	m.gets++
	k := aws.ToString(in.Key)
	if k == m.failedKey {
		return nil, errors.New("synthetic transport failure")
	}
	body, ok := m.objects[k]
	if !ok || aws.ToString(in.IfMatch) != "tag" {
		return nil, errors.New("bad test key or pin")
	}
	hash := sha256.Sum256(body)
	if k == m.corruptKey {
		body = append([]byte{}, body...)
		body[len(body)-1] = 'x'
	}
	return &s3.GetObjectOutput{Body: io.NopCloser(bytes.NewReader(body)), ContentLength: aws.Int64(int64(len(body))), ChecksumSHA256: aws.String(base64.StdEncoding.EncodeToString(hash[:])), ChecksumType: types.ChecksumTypeFullObject, ETag: aws.String("tag"), VersionId: aws.String("version-1"), LastModified: &m.at}, nil
}

func pgOK(t *testing.T, e error) {
	t.Helper()
	if e != nil {
		t.Fatal(e)
	}
}
func pgExec(t *testing.T, db *sql.DB, q string, args ...any) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, e := db.ExecContext(ctx, q, args...)
	pgOK(t, e)
}
func intakePG(t *testing.T) (*sql.DB, *pgstore.Writer, pgstore.Lease, wirev1.Trust) {
	t.Helper()
	dsn := os.Getenv("SITE_USAGE_TEST_DSN")
	if os.Getenv("SITE_USAGE_PG_TEST_CONFIRM") != "LOCAL_SYNTHETIC_ONLY" || dsn != "postgres://p02:p02-local-synthetic@127.0.0.1:5432/p02?sslmode=disable" {
		t.Fatal("refuse non-synthetic target")
	}
	db, e := sql.Open("pgx", dsn)
	pgOK(t, e)
	db.SetMaxOpenConns(2)
	t.Cleanup(func() { _ = db.Close() })
	var absent bool
	pgOK(t, db.QueryRowContext(t.Context(), "SELECT to_regnamespace('site_usage') IS NULL").Scan(&absent))
	if !absent {
		t.Fatal("refuse pre-existing schema")
	}
	_, e = pgstore.Migrate(t.Context(), db)
	pgOK(t, e)
	tr := testTrust()
	roles := []string{"site_usage_test_intake_writer", "site_usage_test_intake_report", "site_usage_test_intake_directory", "site_usage_test_intake_ops", "site_usage_test_intake_reader"}
	// Register cleanup before creating resources; only this test's exact names.
	t.Cleanup(func() {
		pgExec(t, db, "DROP SCHEMA site_usage CASCADE")
		for _, r := range append([]string{"site_usage_test_intake_login"}, roles...) {
			pgExec(t, db, "DROP ROLE IF EXISTS "+r)
		}
	})
	pgExec(t, db, `INSERT INTO site_usage.sites VALUES('main','Main','main.test',true),('aliyun-hk','HK','hk.test',true);
 INSERT INTO site_usage.origins(site_id,source_epoch,source_ref,state,approval_ref) VALUES
 ('main',1,'main-source','active','synthetic'),('aliyun-hk',1,'hk-source','active','synthetic')`)
	pgExec(t, db, `INSERT INTO site_usage.bindings VALUES('aliyun-hk',1,$1,'usage','synthetic',decode(repeat('11',32),'hex'),$2,'hk-usage',$3,$4,1,'active')`, tr.BindingID, tr.Binding.Project, tr.Bucket, tr.Prefix)
	pgExec(t, db, "INSERT INTO site_usage.binding_shards VALUES('aliyun-hk',1,$1,0)", tr.BindingID)
	for _, r := range roles {
		pgExec(t, db, "CREATE ROLE "+r+" NOLOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS")
	}
	pgOK(t, pgstore.InstallAccess(t.Context(), db, pgstore.AccessSpec{Scope: tr.Scope, Writer: roles[0], Report: roles[1], Directory: roles[2], Ops: roles[3], ReaderOwner: roles[4], ApprovalRef: "local-synthetic"}))
	pgExec(t, db, "CREATE ROLE site_usage_test_intake_login LOGIN INHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD 'p02-local-service'; GRANT site_usage_test_intake_writer TO site_usage_test_intake_login")
	u, e := url.Parse(dsn)
	pgOK(t, e)
	u.User = url.UserPassword("site_usage_test_intake_login", "p02-local-service")
	service, e := sql.Open("pgx", u.String())
	pgOK(t, e)
	service.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = service.Close() })
	w, e := pgstore.NewWriter(service, tr.Scope, pgstore.WriterBudget{TransactionTimeout: 2 * time.Second, StatementTimeout: 2 * time.Second, LockTimeout: 250 * time.Millisecond, MaxLeaseTTL: 2 * time.Minute})
	pgOK(t, e)
	l, e := w.Acquire(t.Context(), "intake-test-incarnation", time.Minute)
	pgOK(t, e)
	return db, w, l, tr
}
func syntheticObject(t *testing.T, tr wirev1.Trust, id int64) (string, []byte) {
	t.Helper()
	record := wirev1.Record{SchemaVersion: 1, Kind: "usage", Site: "aliyun-hk", SourceLogID: id, CreatedAt: 1797732001, EventType: "consume", UserID: 7, TokenID: 8, ChannelID: 9, Group: "synthetic", Model: "synthetic", Quota: 30, PromptTokens: 10, CompletionTokens: 20}
	b := wirev1.Batch{SchemaVersion: 1, Binding: tr.Binding, FromCursor: "from", ToCursor: "to", Records: []wirev1.Record{record}, SmokeExcluded: 1}
	if id != 1 {
		b.FromCursor = "late_from"
		b.ToCursor = "late_to"
	}
	body, e := json.Marshal(b)
	pgOK(t, e)
	identity, e := json.Marshal(struct {
		Binding  wirev1.Binding
		From, To string
	}{b.Binding, b.FromCursor, b.ToCursor})
	pgOK(t, e)
	sum := sha256.Sum256(identity)
	return tr.Prefix + "batch=" + hex.EncodeToString(sum[:]) + ".json", body
}
func TestPGIntakeWholeRoundRetryReplayAuditAndQuarantine(t *testing.T) {
	db, w, l, tr := intakePG(t)
	k1, b1 := syntheticObject(t, tr, 1)
	k2, b2 := syntheticObject(t, tr, 2)
	s3mem := &memoryS3{objects: map[string][]byte{k1: b1, k2: b2}, at: time.Unix(1797732000, 0), failedKey: k1}
	reader, e := archiveio.NewReader(s3mem, tr, time.Second)
	pgOK(t, e)
	b := budget()
	b.Round = 10 * time.Second
	b.Discovery = 2 * time.Second
	b.Pending = 5 * time.Second
	b.Audit = 2 * time.Second
	b.Finalize = 100 * time.Millisecond
	r, e := New(w, reader, tr, b)
	pgOK(t, e)
	out, e := r.Run(t.Context(), l)
	if !errors.Is(e, ErrIncomplete) || out.Imported != 1 || out.Retried != 1 || out.Inserted != 1 {
		t.Fatal(out, e)
	}
	var n, receipts int
	var quota string
	check := func(want int) {
		t.Helper()
		pgOK(t, db.QueryRowContext(t.Context(), "SELECT (SELECT count(*) FROM site_usage.events),(SELECT count(*) FROM site_usage.imports),(SELECT coalesce(sum(quota::numeric),0)::text FROM site_usage.events)").Scan(&n, &receipts, &quota))
		if n != want || receipts != want {
			t.Fatal(n, receipts)
		}
	}
	check(1)
	s3mem.failedKey = ""
	pgExec(t, db, "UPDATE site_usage.ingest_jobs SET next_retry=clock_timestamp()-interval '1 second' WHERE state='retry'")
	out, e = r.Run(t.Context(), l)
	pgOK(t, e)
	if out.Imported != 1 || out.Inserted != 1 {
		t.Fatal(out)
	}
	check(2)
	if quota != "60" {
		t.Fatal(quota)
	}
	gets := s3mem.gets
	out, e = r.Run(t.Context(), l)
	pgOK(t, e)
	if s3mem.gets != gets || out.Inserted != 0 || out.Imported != 0 {
		t.Fatal("unchanged metadata fetched without audit due", out)
	}
	pgExec(t, db, "UPDATE site_usage.ingest_jobs SET verified_at=clock_timestamp()-interval '2 hours'")
	out, e = r.Run(t.Context(), l)
	pgOK(t, e)
	if out.Replayed != 1 || out.Audited != 1 || out.Inserted != 0 {
		t.Fatal(out)
	}
	out, e = r.Run(t.Context(), l)
	pgOK(t, e)
	if out.Replayed != 1 || out.Inserted != 0 {
		t.Fatal(out)
	}
	check(2)
	// Unchanged metadata, changed bytes: periodic content verification detects
	// it. Facts and receipts survive; no automatic unblocking or deletion.
	pgExec(t, db, "UPDATE site_usage.ingest_jobs SET verified_at=clock_timestamp()-interval '2 hours' WHERE object_key=$1", k1)
	s3mem.corruptKey = k1
	out, e = r.Run(t.Context(), l)
	if !errors.Is(e, ErrIncomplete) || out.Quarantined != 1 || out.Inserted != 0 {
		t.Fatal(out, e)
	}
	check(2)
	var blocked string
	pgOK(t, db.QueryRowContext(t.Context(), "SELECT blocked_reason FROM site_usage.view_state").Scan(&blocked))
	if blocked != "invalid_archive" {
		t.Fatal(blocked)
	}
	var rejected int
	pgOK(t, db.QueryRowContext(t.Context(), "SELECT count(*) FROM site_usage.ingest_rejections").Scan(&rejected))
	if rejected != 1 {
		t.Fatal(rejected)
	}
	t.Logf("PIPELINE: facts=%d receipts=%d quota=%s rejected=%d scope_block=%s", n, receipts, quota, rejected, blocked)
}
