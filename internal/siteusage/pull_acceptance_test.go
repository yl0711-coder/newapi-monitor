package siteusage

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

var errStagedFault = errors.New("synthetic staging fault")

type controlledSource struct {
	pages map[string]Page
	err   error
}

func (s *controlledSource) PullPage(_ context.Context, b Binding, cursor string, limit int) (Page, error) {
	if b != binding() || limit != MaxBatchRecords {
		return Page{}, ErrBatch
	}
	if s.err != nil {
		return Page{}, s.err
	}
	if p, ok := s.pages[cursor]; ok {
		return p, nil
	}
	return Page{NextCursor: cursor}, nil
}

// Simulates conditional creation and reread using a private test directory,
// so archive objects survive across independently re-opened DB handles.
type fixtureArchive struct {
	dir       string
	putFault  bool
	readFault bool
	corrupt   bool
	writes    int
}

func (s *fixtureArchive) PutObject(_ context.Context, in *s3.PutObjectInput, _ ...func(*s3.Options)) (*s3.PutObjectOutput, error) {
	if s.putFault {
		return nil, errStagedFault
	}
	if aws.ToString(in.IfNoneMatch) != "*" {
		return nil, ErrBatch
	}
	name := filepath.Join(s.dir, filepath.Base(aws.ToString(in.Key)))
	f, err := os.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if errors.Is(err, os.ErrExist) {
		return nil, &smithy.GenericAPIError{Code: "PreconditionFailed"}
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if _, err := io.Copy(f, in.Body); err != nil {
		return nil, err
	}
	if err := f.Sync(); err != nil {
		return nil, err
	}
	s.writes++
	return &s3.PutObjectOutput{}, nil
}

func (s *fixtureArchive) GetObject(_ context.Context, in *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	if s.readFault {
		return nil, errStagedFault
	}
	if s.corrupt {
		return &s3.GetObjectOutput{Body: io.NopCloser(bytes.NewReader([]byte("fault")))}, nil
	}
	f, err := os.Open(filepath.Join(s.dir, filepath.Base(aws.ToString(in.Key))))
	if err != nil {
		return nil, err
	}
	return &s3.GetObjectOutput{Body: f}, nil
}

type failingImporter struct {
	store *SQLiteStore
	fail  bool
}

func (i *failingImporter) ImportArchive(ctx context.Context, key, digest string, bytes []byte) (ImportReceipt, error) {
	if i.fail {
		return ImportReceipt{}, errStagedFault
	}
	return i.store.ImportArchive(ctx, key, digest, bytes)
}

type failingAck struct {
	*SQLiteCheckpoint
	before, after bool
}

func (a *failingAck) Advance(ctx context.Context, b Binding, g uint64, from, to, id string) error {
	if a.before {
		return errStagedFault
	}
	err := a.SQLiteCheckpoint.Advance(ctx, b, g, from, to, id)
	if err == nil && a.after {
		return errStagedFault
	}
	return err
}

func openAcceptanceCursor(t *testing.T, path string) (*SQLiteCheckpoint, *sql.DB) {
	t.Helper()
	db := openTestDB(t, path)
	c, err := OpenSQLiteCheckpoint(t.Context(), db)
	if err != nil {
		t.Fatal(err)
	}
	return c, db
}

func assertCursor(t *testing.T, c *SQLiteCheckpoint, cursor string, gen uint64) {
	t.Helper()
	state, err := c.Read(t.Context(), binding())
	if err != nil || state.Cursor != cursor || state.Generation != gen {
		t.Fatalf("unexpected persisted cursor: %+v %v", state, err)
	}
}

func TestStagePumpDoesNotSkipAfterPullArchiveOrImportFailure(t *testing.T) {
	store := openTestStore(t, filepath.Join(t.TempDir(), "usage.db"))
	cursor, _ := openAcceptanceCursor(t, filepath.Join(t.TempDir(), "cursor.db"))
	if err := cursor.Seed(t.Context(), binding(), "start"); err != nil {
		t.Fatal(err)
	}
	source := &controlledSource{pages: map[string]Page{"start": {"next", []Envelope{event(nil)}}}}
	files := &fixtureArchive{dir: t.TempDir()}
	archive, _ := NewS3Archive(files, "isolated-fixture")
	importer := &failingImporter{store: store}
	p := Pump{Source: source, Checkpoint: cursor, Archive: archive, Import: importer}
	assertFailure := func(step string, writes int) {
		t.Helper()
		if _, err := p.Step(t.Context(), binding()); err == nil || !strings.HasPrefix(err.Error(), step) {
			t.Fatal("wrong failure stage", err)
		}
		assertCursor(t, cursor, "start", 0)
		assertStoreCounts(t, store, 0, 0)
		if writes != files.writes {
			t.Fatalf("got %d archive writes, want %d", files.writes, writes)
		}
	}
	source.err = errStagedFault
	assertFailure("pull page", 0)
	source.err, files.putFault = nil, true
	assertFailure("archive batch", 0)
	files.putFault, files.readFault = false, true
	assertFailure("verify stored archive", 1)
	files.readFault, importer.fail = false, true
	assertFailure("import archived batch", 1)
	importer.fail = false
	run, err := p.Step(t.Context(), binding())
	if err != nil || run.Receipt.Imported != 1 || files.writes != 1 {
		t.Fatalf("resume failed: %+v %v", run, err)
	}
	assertCursor(t, cursor, "next", 1)
	assertStoreCounts(t, store, 1, 1)
}

func TestStagePumpReopensBothStoresAndHandlesLostAcknowledgements(t *testing.T) {
	root := t.TempDir()
	cursorFile, usageFile := filepath.Join(root, "cursor.db"), filepath.Join(root, "usage.db")
	cursor, cursorDB := openAcceptanceCursor(t, cursorFile)
	store := openTestStore(t, usageFile)
	if err := cursor.Seed(t.Context(), binding(), "a"); err != nil {
		t.Fatal(err)
	}
	source := &controlledSource{pages: map[string]Page{
		"a": {"b", []Envelope{event(nil), {"smoke", fixture(map[string]any{"record_kind": "smoke"})}}},
		"b": {"c", []Envelope{event(map[string]any{"source_log_id": 43, "event_type": "refund", "quota": -7})}},
	}}
	files := &fixtureArchive{dir: root}
	archive, _ := NewS3Archive(files, "isolated-fixture")
	ack := &failingAck{SQLiteCheckpoint: cursor, before: true}
	p := Pump{Source: source, Checkpoint: ack, Archive: archive, Import: store}
	if _, err := p.Step(t.Context(), binding()); !errors.Is(err, errStagedFault) {
		t.Fatal("expected failure before checkpoint commit", err)
	}
	assertCursor(t, cursor, "a", 0)
	assertStoreCounts(t, store, 1, 1)
	if err := cursorDB.Close(); err != nil {
		t.Fatal(err)
	}
	if err := store.db.Close(); err != nil {
		t.Fatal(err)
	}
	cursor, _ = openAcceptanceCursor(t, cursorFile)
	store = openTestStore(t, usageFile)
	p.Checkpoint, p.Import = cursor, store
	result, err := p.Step(t.Context(), binding())
	if err != nil || !result.Receipt.Replay || result.Receipt.SmokeExcluded != 1 {
		t.Fatalf("lost receipt on reopen: %+v %v", result, err)
	}
	assertCursor(t, cursor, "b", 1)
	p.Checkpoint = &failingAck{SQLiteCheckpoint: cursor, after: true}
	if _, err := p.Step(t.Context(), binding()); !errors.Is(err, errStagedFault) {
		t.Fatal("expected lost acknowledgement after checkpoint commit", err)
	}
	assertCursor(t, cursor, "c", 2)
	result, err = p.Step(t.Context(), binding())
	if err != nil || result.BatchID != "" || files.writes != 2 {
		t.Fatalf("idle step performed a write: %+v %v", result, err)
	}
	assertStoreCounts(t, store, 2, 2)
	u := mustUsage(t, store, HongKongSite, testMinute, testMinute+60)
	if u.ConsumptionCount != 1 || u.RefundCount != 1 || u.RefundQuota != -7 {
		t.Fatal("retry changed ledgers", u)
	}
}

func TestStageCursorOnlyAcceptsCASAndTheExactLastReplay(t *testing.T) {
	cursor, _ := openAcceptanceCursor(t, filepath.Join(t.TempDir(), "cursor.db"))
	ctx := t.Context()
	h1, h2 := hashBytes([]byte("first")), hashBytes([]byte("second"))
	if err := cursor.Seed(ctx, binding(), "a"); err != nil {
		t.Fatal(err)
	}
	if err := cursor.Seed(ctx, binding(), "z"); !errors.Is(err, ErrCheckpoint) {
		t.Fatal("seed replaced active cursor", err)
	}
	if err := cursor.Advance(ctx, binding(), 0, "a", "b", h1); err != nil {
		t.Fatal(err)
	}
	if err := cursor.Advance(ctx, binding(), 0, "a", "b", h1); err != nil {
		t.Fatal("exact last replay not accepted", err)
	}
	if err := cursor.Advance(ctx, binding(), 0, "a", "b", h2); !errors.Is(err, ErrCheckpoint) {
		t.Fatal("stale conflicting batch not blocked", err)
	}
	assertCursor(t, cursor, "b", 1)
}

func TestStageCursorIsPinnedToItsSeededProject(t *testing.T) {
	cursor, _ := openAcceptanceCursor(t, filepath.Join(t.TempDir(), "cursor.db"))
	ctx := t.Context()
	if err := cursor.Seed(ctx, binding(), "a"); err != nil {
		t.Fatal(err)
	}
	other := binding()
	other.Project = "another-hk-project"
	if _, err := cursor.Read(ctx, other); !errors.Is(err, ErrCheckpoint) {
		t.Fatal("cursor read for a different project", err)
	}
	if err := cursor.Advance(ctx, other, 0, "a", "b", hashBytes([]byte("x"))); !errors.Is(err, ErrCheckpoint) {
		t.Fatal("cursor advanced for a different project", err)
	}
	if err := cursor.Seed(ctx, other, "a"); !errors.Is(err, ErrCheckpoint) {
		t.Fatal("second project seeded the same shard", err)
	}
	bad := binding()
	bad.Project = "Not_Valid"
	if err := cursor.Seed(ctx, bad, "a"); !errors.Is(err, ErrCheckpoint) {
		t.Fatal("malformed project accepted", err)
	}
	assertCursor(t, cursor, "a", 0)
}
