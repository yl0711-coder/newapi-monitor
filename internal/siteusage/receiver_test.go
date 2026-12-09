package siteusage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"testing"
)

type memorySink struct {
	objects map[string][]byte
	fail    bool
	after   func()
}

func (m *memorySink) PutVerified(_ context.Context, key string, body []byte, digest string) error {
	if m.fail {
		return errors.New("synthetic archive failure")
	}
	h := sha256.Sum256(body)
	if hex.EncodeToString(h[:]) != digest {
		return ErrBatch
	}
	if m.objects == nil {
		m.objects = map[string][]byte{}
	}
	if old, ok := m.objects[key]; ok && string(old) != string(body) {
		return ErrBatch
	}
	m.objects[key] = append([]byte(nil), body...)
	if m.after != nil {
		m.after()
	}
	return nil
}

type memoryCursor struct {
	binding        Binding
	cursor, lastID string
	generation     uint64
	fail           bool
}

func (m *memoryCursor) Advance(_ context.Context, b Binding, generation uint64, from, to, id string) error {
	if m.fail || b != m.binding {
		return ErrBatch
	}
	if m.cursor == to && m.lastID == id {
		return nil
	}
	if m.generation != generation || m.cursor != from {
		return ErrBatch
	}
	m.cursor = to
	m.lastID = id
	m.generation++
	return nil
}
func binding() Binding { return Binding{HongKongSite, "example-hk-project", "hk-usage", 0} }
func prepared(t *testing.T) Batch {
	t.Helper()
	b, err := Prepare(binding(), "from", "to", []Envelope{{"usage", fixture(nil)}})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestReceiverArchiveFailureNeverAdvancesCursor(t *testing.T) {
	sink := &memorySink{fail: true}
	cursor := &memoryCursor{binding: binding(), cursor: "from"}
	if _, err := Receive(t.Context(), sink, cursor, 0, prepared(t)); err == nil || cursor.cursor != "from" || cursor.generation != 0 {
		t.Fatal("archive failure advanced cursor")
	}
}

func TestReceiverCheckpointFailureAndReplayDoNotDuplicateArchive(t *testing.T) {
	sink := &memorySink{}
	cursor := &memoryCursor{binding: binding(), cursor: "from", fail: true}
	b := prepared(t)
	if _, err := Receive(t.Context(), sink, cursor, 0, b); err == nil || len(sink.objects) != 1 || cursor.cursor != "from" {
		t.Fatal("lost archive-first recovery boundary")
	}
	cursor.fail = false
	id, err := Receive(t.Context(), sink, cursor, 0, b)
	if err != nil {
		t.Fatal(err)
	}
	id2, err := Receive(t.Context(), sink, cursor, 0, b)
	if err != nil || id != id2 || len(sink.objects) != 1 || cursor.generation != 1 {
		t.Fatal("exact replay was not idempotent", err)
	}
}

func TestReceiverCancellationAfterArchiveDoesNotCommit(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	sink := &memorySink{after: cancel}
	cursor := &memoryCursor{binding: binding(), cursor: "from"}
	if _, err := Receive(ctx, sink, cursor, 0, prepared(t)); !errors.Is(err, context.Canceled) || cursor.cursor != "from" || len(sink.objects) != 1 {
		t.Fatal("cancelled archive advanced checkpoint", err)
	}
}

func TestReceiverSmokeAndIdlePollNeverCreateUsageOrCoverage(t *testing.T) {
	b, err := Prepare(binding(), "from", "to", []Envelope{{"smoke", fixture(map[string]any{"record_kind": "smoke"})}})
	if err != nil || len(b.Records) != 0 || b.SmokeExcluded != 1 {
		t.Fatal("smoke not excluded")
	}
	sink := &memorySink{}
	cursor := &memoryCursor{binding: binding(), cursor: "from"}
	if _, err := Receive(t.Context(), sink, cursor, 0, b); err != nil {
		t.Fatal(err)
	}
	idle, err := Prepare(binding(), "to", "to", nil)
	if err != nil {
		t.Fatal(err)
	}
	if id, err := Receive(t.Context(), sink, cursor, 1, idle); err != nil || id != "" || cursor.generation != 1 || len(sink.objects) != 1 {
		t.Fatal("idle poll performed writes")
	}
}

func TestReceiverRejectsMixedSitesInvalidBindingsAndConflictingArchive(t *testing.T) {
	if _, err := Prepare(binding(), "from", "to", []Envelope{{"usage", fixture(map[string]any{"site_id": MainSite})}}); err == nil {
		t.Fatal("cross-site record accepted")
	}
	wrong := binding()
	wrong.Logstore = "runtime-log"
	if _, err := Prepare(wrong, "from", "to", nil); err == nil {
		t.Fatal("runtime log cursor namespace accepted")
	}
	sink := &memorySink{}
	cursor := &memoryCursor{binding: binding(), cursor: "from"}
	b := prepared(t)
	if _, err := Receive(t.Context(), sink, cursor, 0, b); err != nil {
		t.Fatal(err)
	}
	b.Records[0].Quota++
	if _, err := Receive(t.Context(), sink, cursor, 0, b); err == nil || cursor.generation != 1 {
		t.Fatal("conflicting body overwrote accepted archive")
	}
}
