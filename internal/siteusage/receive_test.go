package siteusage

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"
)

type receiverFixture struct {
	r      Receiver
	source *controlledSource
	files  *fixtureArchive
	cursor *SQLiteCheckpoint
	ack    *failingAck
}

func newReceiverFixture(t *testing.T, pages map[string]Page) receiverFixture {
	t.Helper()
	cursor, _ := openAcceptanceCursor(t, filepath.Join(t.TempDir(), "cursor.db"))
	if err := cursor.Seed(t.Context(), binding(), "start"); err != nil {
		t.Fatal(err)
	}
	f := receiverFixture{source: &controlledSource{pages: pages}, files: &fixtureArchive{dir: t.TempDir()}, cursor: cursor}
	f.ack = &failingAck{SQLiteCheckpoint: cursor}
	archive, err := NewS3Archive(f.files, "isolated-fixture")
	if err != nil {
		t.Fatal(err)
	}
	f.r = Receiver{Source: f.source, Checkpoint: f.ack, Archive: archive}
	return f
}

func TestReceiverKeepsCursorUntilArchiveIsReadBack(t *testing.T) {
	smoke := Envelope{"smoke", fixture(map[string]any{"record_kind": "smoke", "source_log_id": 99})}
	f := newReceiverFixture(t, map[string]Page{"start": {"next", []Envelope{event(nil), smoke}}})
	fail := func(stage string, writes int) {
		t.Helper()
		if _, err := f.r.Step(t.Context(), binding()); err == nil || !strings.HasPrefix(err.Error(), stage) {
			t.Fatalf("want failure at %q, got %v", stage, err)
		}
		assertCursor(t, f.cursor, "start", 0)
		if f.files.writes != writes {
			t.Fatalf("got %d archive writes, want %d", f.files.writes, writes)
		}
	}
	f.source.err = errStagedFault
	fail("pull page", 0)
	f.source.err, f.files.putFault = nil, true
	fail("archive batch", 0)
	f.files.putFault, f.files.readFault = false, true
	fail("verify stored archive", 1)
	// The object now exists; a corrupted copy is caught by the create-only
	// retry's own comparison, before any read-back.
	f.files.readFault, f.files.corrupt = false, true
	fail("archive batch", 1)
	f.files.corrupt, f.ack.before = false, true
	if _, err := f.r.Step(t.Context(), binding()); !errors.Is(err, errStagedFault) {
		t.Fatal("cursor failure not reported", err)
	}
	assertCursor(t, f.cursor, "start", 0)
	f.ack.before = false
	res, err := f.r.Step(t.Context(), binding())
	if err != nil || res.Idle || res.Records != 1 || res.SmokeExcluded != 1 || !validDigest(res.BatchID) {
		t.Fatalf("resume failed: %+v %v", res, err)
	}
	assertCursor(t, f.cursor, "next", 1)
	if f.files.writes != 1 {
		t.Fatalf("replay wrote a second object: %d", f.files.writes)
	}
}

func TestReceiverLostAcknowledgementReplaysWithoutSecondObject(t *testing.T) {
	f := newReceiverFixture(t, map[string]Page{"start": {"next", []Envelope{event(nil)}}})
	f.ack.after = true
	if _, err := f.r.Step(t.Context(), binding()); !errors.Is(err, errStagedFault) {
		t.Fatal("lost acknowledgement not reported", err)
	}
	assertCursor(t, f.cursor, "next", 1)
	f.ack.after = false
	res, err := f.r.Step(t.Context(), binding())
	if err != nil || !res.Idle || res.BatchID != "" || f.files.writes != 1 {
		t.Fatalf("after advanced cursor want idle without writes: %+v %v writes=%d", res, err, f.files.writes)
	}
}

func TestReceiverIdleAndInvalidPagesDoNotMoveCursor(t *testing.T) {
	bad := Envelope{"usage", fixture(map[string]any{"site_id": MainSite})}
	f := newReceiverFixture(t, map[string]Page{"start": {"next", []Envelope{event(nil), bad}}})
	if _, err := f.r.Step(t.Context(), binding()); err == nil || !strings.HasPrefix(err.Error(), "validate page") {
		t.Fatal("invalid record accepted", err)
	}
	assertCursor(t, f.cursor, "start", 0)
	f.source.pages = nil
	res, err := f.r.Step(t.Context(), binding())
	if err != nil || !res.Idle || f.files.writes != 0 {
		t.Fatalf("idle poll wrote or failed: %+v %v", res, err)
	}
	assertCursor(t, f.cursor, "start", 0)
	unseeded := binding()
	unseeded.ShardID = 1
	if _, err := f.r.Step(t.Context(), unseeded); !errors.Is(err, ErrCheckpoint) {
		t.Fatal("unseeded shard started without an explicit cursor", err)
	}
}
