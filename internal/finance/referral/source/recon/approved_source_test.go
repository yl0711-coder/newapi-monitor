//go:build linux || darwin

package recon

import (
	"bytes"
	"context"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"
	"time"
)

func approvedFixture(t *testing.T) (*Archive, string, ApprovedOriginal, []byte) {
	t.Helper()
	a, dir := archiveFixture(t)
	p := permit()
	b := factBytes(basicRows()...)
	_ = fixedArtifact(&p, b)
	now := time.Now().Unix()
	e := ApprovedOriginal{Ref: "fixture-only-original", OperatorPerson: "fixture-operator", ApprovalRef: "fixture-independent-approval",
		Permit: p, ValidFrom: now - 60, ValidUntil: now + 3600}
	return a, dir, e, b
}

func approvedScope(e ApprovedOriginal) SourceScope {
	return SourceScope{e.Permit.SiteID, e.Permit.SourceEpoch, e.Permit.NamespaceProof}
}

func TestApprovedSourceFixedExactReplayReadAndReopen(t *testing.T) {
	a, dir, e, body := approvedFixture(t)
	entries := []ApprovedOriginal{e}
	r, err := NewApprovedReceiver(a, approvedScope(e), entries)
	if err != nil {
		t.Fatal(err)
	}
	entries[0].OperatorPerson = "mutated-caller"
	first, replay, err := r.ReceiveOriginal(t.Context(), e.Ref, e.OperatorPerson, fixedArtifact(&e.Permit, body), nil)
	if err != nil || replay || first.Status != "verified-not-imported" || first.ID != approvedReceiptID(e) {
		t.Fatal(first, replay, err)
	}
	next, replay, err := r.ReceiveOriginal(t.Context(), e.Ref, e.OperatorPerson, fixedArtifact(&e.Permit, body), nil)
	if err != nil || !replay || !reflect.DeepEqual(first, next) {
		t.Fatal("replay", err)
	}
	_, b, err := r.ReadOriginal(t.Context(), e.Ref, e.OperatorPerson, first.ID)
	if err != nil || len(b.Rows) != 7 || b.Users[0].Revenue != 242000000 || b.Users[0].ActualCost != 160000000 {
		t.Fatal("read", err)
	}
	if err = a.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, err = r.ReadOriginal(t.Context(), e.Ref, e.OperatorPerson, first.ID); !errors.Is(err, ErrArchiveClosed) {
		t.Fatal(err)
	}
	a, err = OpenArchive(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	r, err = NewApprovedReceiver(a, approvedScope(e), []ApprovedOriginal{e})
	if err != nil {
		t.Fatal(err)
	}
	got, _, err := r.ReadOriginal(t.Context(), e.Ref, e.OperatorPerson, first.ID)
	if err != nil || !reflect.DeepEqual(first, got) {
		t.Fatal("reopen", err)
	}
}

func TestApprovedSourceRejectsUnboundScopeAndCatalog(t *testing.T) {
	a, _, e, _ := approvedFixture(t)
	for _, change := range []func(*ApprovedOriginal){
		func(e *ApprovedOriginal) { e.Ref = "" },
		func(e *ApprovedOriginal) { e.OperatorPerson = "" },
		func(e *ApprovedOriginal) { e.ApprovalRef = "" },
		func(e *ApprovedOriginal) { e.Permit.SiteID = "other-site" },
		func(e *ApprovedOriginal) { e.Permit.SourceEpoch = "rebuilt-epoch" },
		func(e *ApprovedOriginal) { e.Permit.NamespaceProof = "different binding" },
		func(e *ApprovedOriginal) { e.Permit.ProducerBuild = "" },
		func(e *ApprovedOriginal) { e.Permit.ManifestSHA256 = "" },
		func(e *ApprovedOriginal) { e.Permit.FactsSHA256 = "" },
		func(e *ApprovedOriginal) { e.EvidenceSHA256 = strings.Repeat("e", 64) },
		func(e *ApprovedOriginal) { e.ValidFrom = 0 },
		func(e *ApprovedOriginal) { e.ValidUntil = e.ValidFrom },
		func(e *ApprovedOriginal) { e.ValidUntil = 253402300800 },
	} {
		next := e
		change(&next)
		if _, err := NewApprovedReceiver(a, approvedScope(e), []ApprovedOriginal{next}); !errors.Is(err, ErrInvalid) {
			t.Fatal("bad catalog accepted", err)
		}
	}
	for _, entries := range [][]ApprovedOriginal{nil, {e, e}, make([]ApprovedOriginal, 33)} {
		if _, err := NewApprovedReceiver(a, approvedScope(e), entries); !errors.Is(err, ErrInvalid) {
			t.Fatal("unbounded/duplicate catalog", err)
		}
	}
	if _, err := NewApprovedReceiver(a, SourceScope{}, []ApprovedOriginal{e}); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
}

type approvedCountReader struct{ reads int }

func (r *approvedCountReader) Read([]byte) (int, error) { r.reads++; return 0, io.EOF }

func TestApprovedSourceScopeTimeAndHashRefusalBeforeAnyWrite(t *testing.T) {
	a, dir, e, body := approvedFixture(t)
	for _, change := range []func(*ApprovedOriginal){
		func(e *ApprovedOriginal) { e.ValidUntil = time.Now().Unix() },
		func(e *ApprovedOriginal) {
			e.ValidFrom = time.Now().Add(time.Hour).Unix()
			e.ValidUntil = e.ValidFrom + 60
		},
	} {
		next := e
		change(&next)
		r, err := NewApprovedReceiver(a, approvedScope(e), []ApprovedOriginal{next})
		if err != nil {
			t.Fatal(err)
		}
		f := fixedArtifact(&e.Permit, body)
		counter := &approvedCountReader{}
		f.Body = counter
		if _, _, err = r.ReceiveOriginal(t.Context(), e.Ref, e.OperatorPerson, f, nil); !errors.Is(err, ErrInvalid) || counter.reads != 0 {
			t.Fatal("time admission read input", err)
		}
	}
	r, err := NewApprovedReceiver(a, approvedScope(e), []ApprovedOriginal{e})
	if err != nil {
		t.Fatal(err)
	}
	for _, who := range []struct{ ref, person string }{{"not-approved", e.OperatorPerson}, {e.Ref, "other-operator"}} {
		f := fixedArtifact(&e.Permit, body)
		counter := &approvedCountReader{}
		f.Body = counter
		if _, _, err = r.ReceiveOriginal(t.Context(), who.ref, who.person, f, nil); !errors.Is(err, ErrInvalid) || counter.reads != 0 {
			t.Fatal("scope read", err)
		}
	}
	before := archiveEntries(t, dir)
	f := fixedArtifact(&e.Permit, body)
	f.Body = bytes.NewReader(append(append([]byte{}, body...), '\n'))
	if _, _, err = r.ReceiveOriginal(t.Context(), e.Ref, e.OperatorPerson, f, nil); !errors.Is(err, ErrInvalid) {
		t.Fatal("unpinned bytes", err)
	}
	f = fixedArtifact(&e.Permit, body)
	f.Body = &failedArchiveReader{}
	if _, _, err = r.ReceiveOriginal(t.Context(), e.Ref, e.OperatorPerson, f, nil); !errors.Is(err, ErrUnavailable) {
		t.Fatal("transport failure misclassified", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err = r.ReceiveOriginal(ctx, e.Ref, e.OperatorPerson, fixedArtifact(&e.Permit, body), nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(before, archiveEntries(t, dir)) {
		t.Fatal("refusal wrote archive")
	}
}

func TestApprovedSourceCurrentPinsBothDigestsAndReadReferences(t *testing.T) {
	a, dir, e, body := approvedFixture(t)
	f, v := pair(&e.Permit, body, auditDocument(body))
	b, err := io.ReadAll(v.Body)
	if err != nil {
		t.Fatal(err)
	}
	v.Body = bytes.NewReader(b)
	e.Permit.FactsSHA256 = hash(body)
	e.EvidenceSHA256 = hash(b)
	r, err := NewApprovedReceiver(a, approvedScope(e), []ApprovedOriginal{e})
	if err != nil {
		t.Fatal(err)
	}
	first, _, err := r.ReceiveOriginal(t.Context(), e.Ref, e.OperatorPerson, f, &v)
	if err != nil {
		t.Fatal(err)
	}
	before := archiveEntries(t, dir)
	doc := auditDocument(body)
	doc["limitations"] = []string{"changed proof same money"}
	f, v = pair(&e.Permit, body, doc)
	if _, _, err = r.ReceiveOriginal(t.Context(), e.Ref, e.OperatorPerson, f, &v); !errors.Is(err, ErrInvalid) {
		t.Fatal("same facts different evidence accepted", err)
	}
	if !reflect.DeepEqual(before, archiveEntries(t, dir)) {
		t.Fatal("wrong evidence was persisted")
	}
	for _, id := range []string{"legacy-review-" + first.ID, strings.Repeat("f", 64)} {
		if _, _, err = r.ReadOriginal(t.Context(), e.Ref, e.OperatorPerson, id); !errors.Is(err, ErrInvalid) {
			t.Fatal("unapproved receipt read", err)
		}
	}
	if _, _, err = r.ReadOriginal(t.Context(), e.Ref, "someone-else", first.ID); !errors.Is(err, ErrInvalid) {
		t.Fatal("wrong person read", err)
	}
	if _, _, err = r.ReadOriginal(t.Context(), e.Ref, e.OperatorPerson, first.ID); err != nil {
		t.Fatal(err)
	}
}

func TestApprovedSourceBackpressureAndBoundedRead(t *testing.T) {
	a, dir, e, body := approvedFixture(t)
	r, err := NewApprovedReceiver(a, approvedScope(e), []ApprovedOriginal{e})
	if err != nil {
		t.Fatal(err)
	}
	f := fixedArtifact(&e.Permit, body)
	counter := &approvedCountReader{}
	f.Body = counter
	a.admission <- struct{}{}
	_, _, err = r.ReceiveOriginal(t.Context(), e.Ref, e.OperatorPerson, f, nil)
	<-a.admission
	if !errors.Is(err, ErrArchiveBusy) || counter.reads != 0 {
		t.Fatal("busy receiver read input", err)
	}
	f = fixedArtifact(&e.Permit, body)
	f.Body = &repeatedArchiveReader{remaining: maxBytes + 1}
	before := archiveEntries(t, dir)
	if _, _, err = r.ReceiveOriginal(t.Context(), e.Ref, e.OperatorPerson, f, nil); !errors.Is(err, ErrInvalid) {
		t.Fatal("unbounded source", err)
	}
	if !reflect.DeepEqual(before, archiveEntries(t, dir)) {
		t.Fatal("overlimit reception wrote files")
	}
}
