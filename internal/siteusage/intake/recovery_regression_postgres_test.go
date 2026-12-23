//go:build siteusage_pgtest

package intake

import (
	"context"
	"errors"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/archiveio"
	"testing"
	"time"
)

type timeoutArchive struct {
	*archiveio.Reader
	fail bool
}

func (a *timeoutArchive) Fetch(ctx context.Context, ref archiveio.ObjectRef) (archiveio.Evidence, error) {
	if a.fail {
		return archiveio.Evidence{}, errors.Join(archiveio.ErrObject, context.DeadlineExceeded)
	}
	return a.Reader.Fetch(ctx, ref)
}
func TestPGIntakeVerificationTimeoutThenRecoveryIsExactlyOnce(t *testing.T) {
	db, w, l, tr := intakePG(t)
	k, body := syntheticObject(t, tr, 1)
	m := &memoryS3{objects: map[string][]byte{k: body}, at: time.Unix(1797732000, 0)}
	reader, e := archiveio.NewReader(m, tr, time.Second)
	pgOK(t, e)
	archive := &timeoutArchive{reader, true}
	r, e := New(w, archive, tr, budget())
	pgOK(t, e)
	out, e := r.Run(t.Context(), l)
	if !errors.Is(e, ErrIncomplete) || out.Retried != 1 || out.Quarantined != 0 || out.Inserted != 0 {
		t.Fatal(out, e)
	}
	var rejected, views int
	var state string
	pgOK(t, db.QueryRow("SELECT (SELECT count(*) FROM site_usage.ingest_rejections),(SELECT count(*) FROM site_usage.view_state),(SELECT state FROM site_usage.ingest_jobs)").Scan(&rejected, &views, &state))
	if rejected != 0 || views != 0 || state != "retry" {
		t.Fatal(rejected, views, state)
	}
	pgExec(t, db, "UPDATE site_usage.ingest_jobs SET next_retry=clock_timestamp()-interval '1 second'")
	archive.fail = false
	out, e = r.Run(t.Context(), l)
	pgOK(t, e)
	if out.Inserted != 1 {
		t.Fatal(out)
	}
	out, e = r.Run(t.Context(), l)
	pgOK(t, e)
	if out.Inserted != 0 {
		t.Fatal(out)
	}
	var facts, receipts int
	pgOK(t, db.QueryRow("SELECT (SELECT count(*) FROM site_usage.events),(SELECT count(*) FROM site_usage.imports)").Scan(&facts, &receipts))
	if facts != 1 || receipts != 1 {
		t.Fatal(facts, receipts)
	}
}

type invalidPageS3 struct{ *memoryS3 }

func (m invalidPageS3) ListObjectsV2(context.Context, *s3.ListObjectsV2Input, ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
	return &s3.ListObjectsV2Output{}, nil
}
func TestPGIntakeInvalidListPreservesProgressButProcessesOldQueue(t *testing.T) {
	db, w, l, tr := intakePG(t)
	k, body := syntheticObject(t, tr, 1)
	at := time.Unix(1797732000, 0)
	p, e := w.ScanPosition(t.Context(), l, tr)
	pgOK(t, e)
	page := su.ArchivePage{Objects: []su.ArchiveCandidate{{Key: k, Size: int64(len(body)), ETag: "tag", ModifiedAt: at}}, Next: "pending-page"}
	_, e = w.Discover(t.Context(), l, tr, p, page)
	pgOK(t, e)
	before, e := w.ScanPosition(t.Context(), l, tr)
	pgOK(t, e)
	m := &memoryS3{objects: map[string][]byte{k: body}, at: at}
	rd, e := archiveio.NewReader(invalidPageS3{m}, tr, time.Second)
	pgOK(t, e)
	r, e := New(w, rd, tr, budget())
	pgOK(t, e)
	out, e := r.Run(t.Context(), l)
	if !errors.Is(e, ErrIncomplete) || !errors.Is(e, archiveio.ErrListing) || out.PageCommitted || out.Inserted != 1 {
		t.Fatal(out, e)
	}
	after, e := w.ScanPosition(t.Context(), l, tr)
	pgOK(t, e)
	if before != after {
		t.Fatal(before, after)
	}
	var complete int
	pgOK(t, db.QueryRow("SELECT last_complete_round FROM site_usage.scan_state").Scan(&complete))
	if complete != 0 {
		t.Fatal(complete)
	}
}
