//go:build linux || darwin

package recon

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func archiveFixture(t *testing.T) (*Archive, string) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "originals")
	if e := os.Mkdir(dir, 0700); e != nil {
		t.Fatal(e)
	}
	a, e := OpenArchive(dir)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { _ = a.Close() })
	a.now = func() time.Time { return time.Unix(1798100000, 0) }
	return a, dir
}
func receiveFixed(t *testing.T, a *Archive) (Receipt, bool, error) {
	t.Helper()
	p := permit()
	b := factBytes(basicRows()...)
	f := fixedArtifact(&p, b)
	f.Header.Set("Authorization", "fixture-must-not-be-persisted")
	f.Header.Set("Set-Cookie", "fixture-cookie-must-not-be-persisted")
	return a.Receive(t.Context(), p, f, nil)
}
func archiveEntries(t *testing.T, dir string) []string {
	t.Helper()
	entries, e := os.ReadDir(dir)
	if e != nil {
		t.Fatal(e)
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

func TestArchiveFixedReplayReopenOriginalsAndScope(t *testing.T) {
	a, dir := archiveFixture(t)
	r, replay, e := receiveFixed(t, a)
	if e != nil || replay || r.Status != "verified-not-imported" || r.Rows != 7 || r.Users != 2 || r.Company != 3 || !validDigest(r.ID) || r.EvidenceBytes != 0 {
		t.Fatal(r, replay, e)
	}
	raw := factBytes(basicRows()...)
	got, e := os.ReadFile(filepath.Join(dir, r.ID, "facts.csv"))
	if e != nil || !bytes.Equal(got, raw) || r.FactsBytes != int64(len(raw)) {
		t.Fatal("original changed", e)
	}
	manifest, e := os.ReadFile(filepath.Join(dir, r.ID, "receipt.json"))
	if e != nil || bytes.Contains(manifest, []byte("must-not-be-persisted")) {
		t.Fatal("unapproved response header persisted", e)
	}
	a.now = func() time.Time { return time.Unix(1798200000, 0) }
	second, replay, e := receiveFixed(t, a)
	if e != nil || !replay || !reflect.DeepEqual(second, r) {
		t.Fatal("replay changed completion time", second, e)
	}
	if names := archiveEntries(t, dir); len(names) != 2 {
		t.Fatal("replay created extra objects", names)
	}
	if e = a.Close(); e != nil {
		t.Fatal(e)
	}
	if _, _, e = a.Read(t.Context(), r.ID); !errors.Is(e, ErrArchiveClosed) {
		t.Fatal("read after close", e)
	}
	if _, _, e = receiveFixed(t, a); !errors.Is(e, ErrArchiveClosed) {
		t.Fatal("receive after close", e)
	}
	a, e = OpenArchive(dir)
	if e != nil {
		t.Fatal(e)
	}
	defer a.Close()
	read, batch, e := a.Read(t.Context(), r.ID)
	if e != nil || !reflect.DeepEqual(read, r) || batch.SiteID != "main-fixture" || batch.SourceEpoch != "e1" || batch.Users[0].ActualCost != 160000000 || batch.Users[0].EstimatedCost != 10000000 || batch.Users[1].UnknownRows != 1 || len(batch.Company) != 3 || batch.ReportedStrictReady || len(batch.Limitations) != 5 {
		t.Fatal("reopen lost scope, company or pending semantics", e)
	}
	company := make(map[string]int64)
	for _, row := range batch.Company {
		company[row.Source] = row.CostMicro
	}
	if !reflect.DeepEqual(company, map[string]int64{"recon:unmatched": 10000000, "recon:own_pool_excess": 20000000, "recon:margin_floor": 5000000}) {
		t.Fatal("company rows changed", company)
	}
	for _, mutate := range []func(*Permit){func(p *Permit) { p.SiteID = "hk-fixture" }, func(p *Permit) { p.SourceEpoch = "e2" }, func(p *Permit) { p.ManifestSHA256 = strings.Repeat("d", 64) }, func(p *Permit) { p.NamespaceProof = "another approved fixture" }} {
		p := permit()
		mutate(&p)
		f := fixedArtifact(&p, raw)
		next, replay, e := a.Receive(t.Context(), p, f, nil)
		if e != nil || replay || next.ID == r.ID {
			t.Fatal("namespace or permit conflated", e)
		}
	}
}

func TestArchiveCurrentEvidenceNotMoneyIdentity(t *testing.T) {
	a, _ := archiveFixture(t)
	data := factBytes(basicRows()...)
	p := permit()
	doc := auditDocument(data)
	f, v := pair(&p, data, doc)
	r, replay, e := a.Receive(t.Context(), p, f, &v)
	if e != nil || replay || r.Permit.Sequence != 0 || r.EvidenceBytes <= 0 {
		t.Fatal(r, e)
	}
	_, batch, e := a.Read(t.Context(), r.ID)
	if e != nil || batch.Quality == nil || batch.Users[0].BeforeCost == nil || *batch.Users[0].BeforeCost != 195000000 || len(batch.Users) != 2 {
		t.Fatal("lost audit quality", e)
	}
	doc["limitations"] = []string{"changed evidence, same amounts"}
	f, v = pair(&p, data, doc)
	next, replay, e := a.Receive(t.Context(), p, f, &v)
	if e != nil || replay || next.ID == r.ID || next.FactsSHA256 != r.FactsSHA256 || next.EvidenceSHA256 == r.EvidenceSHA256 {
		t.Fatal("evidence replacement treated as replay", e)
	}
	f, v = pair(&p, data, doc)
	again, replay, e := a.Receive(t.Context(), p, f, &v)
	if e != nil || !replay || !reflect.DeepEqual(again, next) {
		t.Fatal("current replay", e)
	}
}

type failedArchiveReader struct{ used bool }

func (r *failedArchiveReader) Read(b []byte) (int, error) {
	if r.used {
		return 0, errors.New("fixture interrupted stream")
	}
	r.used = true
	return copy(b, header[0]), nil
}

type repeatedArchiveReader struct{ remaining int64 }

func (r *repeatedArchiveReader) Read(b []byte) (int, error) {
	if r.remaining == 0 {
		return 0, io.EOF
	}
	n := len(b)
	if int64(n) > r.remaining {
		n = int(r.remaining)
	}
	for i := range b[:n] {
		b[i] = 'x'
	}
	r.remaining -= int64(n)
	return n, nil
}
func TestArchiveRejectsInputsWithoutPublishingOrLeavingTemps(t *testing.T) {
	for _, name := range []string{"cancelled", "nil-facts", "fixed-extra-audit", "current-no-audit", "nil-audit", "bad-permit", "bad-header", "wrong-hash", "stream-error", "oversize", "mispaired"} {
		t.Run(name, func(t *testing.T) {
			a, dir := archiveFixture(t)
			p := permit()
			data := factBytes(basicRows()...)
			f := fixedArtifact(&p, data)
			var evidence *Artifact
			ctx := t.Context()
			switch name {
			case "cancelled":
				c, cancel := context.WithCancel(ctx)
				cancel()
				ctx = c
			case "nil-facts":
				f.Body = nil
			case "fixed-extra-audit":
				evidence = &Artifact{Body: strings.NewReader("{}")}
			case "current-no-audit":
				p.Sequence = 0
			case "nil-audit":
				p.Sequence = 0
				evidence = &Artifact{}
			case "bad-permit":
				p.SourceEpoch = ""
			case "bad-header":
				f.Header.Add("X-Recon-Close-Seq", "2")
			case "wrong-hash":
				f.Body = strings.NewReader("wrong")
			case "stream-error":
				f.Body = &failedArchiveReader{}
			case "oversize":
				f.Body = &repeatedArchiveReader{remaining: maxBytes + 1}
			case "mispaired":
				var v Artifact
				f, v = pair(&p, data, auditDocument(data))
				f.Body = strings.NewReader(string(data) + "\n")
				evidence = &v
			}
			if r, _, e := a.Receive(ctx, p, f, evidence); e == nil || r.ID != "" {
				t.Fatal("bad source published", e)
			}
			if names := archiveEntries(t, dir); !reflect.DeepEqual(names, []string{"archive.lock"}) {
				t.Fatal("unpublished temps left", names)
			}
		})
	}
}

func TestArchiveRejectsUnsafeRootLockAndForeignDestinations(t *testing.T) {
	a, dir := archiveFixture(t)
	if other, e := OpenArchive(dir); !errors.Is(e, ErrArchiveBusy) {
		if other != nil {
			_ = other.Close()
		}
		t.Fatal("two writers", e)
	}
	for _, name := range []string{"relative", "root-link", "public-root", "lock-link", "lock-hardlink"} {
		t.Run(name, func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "root")
			if e := os.Mkdir(root, 0700); e != nil {
				t.Fatal(e)
			}
			path := root
			switch name {
			case "relative":
				path = "relative"
			case "root-link":
				path = filepath.Join(t.TempDir(), "link")
				if e := os.Symlink(root, path); e != nil {
					t.Fatal(e)
				}
			case "public-root":
				if e := os.Chmod(root, 0755); e != nil {
					t.Fatal(e)
				}
			default:
				target := filepath.Join(t.TempDir(), "target")
				if e := os.WriteFile(target, []byte("keep"), 0600); e != nil {
					t.Fatal(e)
				}
				link := os.Symlink
				if name == "lock-hardlink" {
					link = os.Link
				}
				if e := link(target, filepath.Join(root, "archive.lock")); e != nil {
					t.Fatal(e)
				}
			}
			if other, e := OpenArchive(path); e == nil {
				_ = other.Close()
				t.Fatal("unsafe path accepted")
			}
		})
	}
	_ = a.Close()
}

func TestArchiveNoOverwriteAndReadRejectsTampering(t *testing.T) {
	for _, name := range []string{"facts", "manifest-count", "manifest-duplicate", "missing-original", "extra-file", "facts-link", "facts-hardlink", "facts-public", "bundle-link", "empty-destination"} {
		t.Run(name, func(t *testing.T) {
			a, dir := archiveFixture(t)
			r, _, e := receiveFixed(t, a)
			if e != nil {
				t.Fatal(e)
			}
			bundle := filepath.Join(dir, r.ID)
			facts := filepath.Join(bundle, "facts.csv")
			manifest := filepath.Join(bundle, "receipt.json")
			var changeErr error
			switch name {
			case "facts":
				changeErr = os.WriteFile(facts, []byte("corrupted"), 0600)
			case "manifest-count":
				r.Rows++
				b, _ := json.Marshal(r)
				changeErr = os.WriteFile(manifest, b, 0600)
			case "manifest-duplicate":
				b, _ := os.ReadFile(manifest)
				changeErr = os.WriteFile(manifest, append(b[:len(b)-1], []byte(`,"Version":1}`)...), 0600)
			case "missing-original":
				changeErr = os.Remove(facts)
			case "extra-file":
				changeErr = os.WriteFile(filepath.Join(bundle, "unapproved"), []byte("keep"), 0600)
			case "facts-link", "facts-hardlink":
				target := filepath.Join(t.TempDir(), "target")
				if e := os.Rename(facts, target); e != nil {
					t.Fatal(e)
				}
				link := os.Symlink
				if name == "facts-hardlink" {
					link = os.Link
				}
				changeErr = link(target, facts)
			case "facts-public":
				changeErr = os.Chmod(facts, 0644)
			case "bundle-link":
				target := filepath.Join(t.TempDir(), "bundle")
				if e := os.Rename(bundle, target); e != nil {
					t.Fatal(e)
				}
				changeErr = os.Symlink(target, bundle)
			case "empty-destination":
				if e := os.Remove(facts); e != nil {
					t.Fatal(e)
				}
				changeErr = os.Remove(manifest)
			}
			if changeErr != nil {
				t.Fatal(changeErr)
			}
			if _, _, e = a.Read(t.Context(), r.ID); e == nil {
				t.Fatal("corrupt or foreign original accepted")
			}
			before := archiveEntries(t, bundle)
			if _, _, e = receiveFixed(t, a); e == nil {
				t.Fatal("bad existing destination replaced")
			}
			if after := archiveEntries(t, bundle); !reflect.DeepEqual(after, before) {
				t.Fatal("foreign destination was changed", before, after)
			}
		})
	}
}

type blockingArchiveReader struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
	r       io.Reader
}

func (r *blockingArchiveReader) Read(b []byte) (int, error) {
	r.once.Do(func() {
		close(r.entered)
		<-r.release
	})
	return r.r.Read(b)
}
func TestArchiveBoundedConcurrentReceiveAndClosedWait(t *testing.T) {
	a, dir := archiveFixture(t)
	p := permit()
	data := factBytes(basicRows()...)
	f := fixedArtifact(&p, data)
	r := &blockingArchiveReader{make(chan struct{}), make(chan struct{}), sync.Once{}, f.Body}
	f.Body = r
	done := make(chan error, 1)
	go func() { _, _, e := a.Receive(t.Context(), p, f, nil); done <- e }()
	<-r.entered
	if _, _, e := receiveFixed(t, a); !errors.Is(e, ErrArchiveBusy) {
		t.Fatal("second stream admitted", e)
	}
	if _, _, e := a.Read(t.Context(), strings.Repeat("a", 64)); !errors.Is(e, ErrArchiveBusy) {
		t.Fatal("unbounded archive read admitted", e)
	}
	closed := make(chan error, 1)
	go func() { closed <- a.Close() }()
	select {
	case e := <-closed:
		t.Fatal("closed FD during receive", e)
	case <-time.After(10 * time.Millisecond):
	}
	close(r.release)
	if e := <-done; e != nil {
		t.Fatal(e)
	}
	if e := <-closed; e != nil {
		t.Fatal(e)
	}
	if len(archiveEntries(t, dir)) != 2 {
		t.Fatal("unexpected partial receipt")
	}
}

func TestArchiveUnknownPublicationKeepsOriginalsAndReconciles(t *testing.T) {
	a, dir := archiveFixture(t)
	a.disk.syncParent = func() error { return errors.New("injected parent fsync failure") }
	r, replay, e := receiveFixed(t, a)
	if !errors.Is(e, ErrArchiveUnknown) || replay || !validDigest(r.ID) || r.Status != "" {
		t.Fatal("ambiguous publication treated as success/failure", r, e)
	}
	if names := archiveEntries(t, filepath.Join(dir, r.ID)); len(names) != 2 {
		t.Fatal("published originals removed", names)
	}
	if _, _, e := a.Read(t.Context(), r.ID); !errors.Is(e, ErrArchiveUnknown) {
		t.Fatal("readability confused with durable publication", e)
	}
	if _, _, e := receiveFixed(t, a); !errors.Is(e, ErrArchiveUnknown) {
		t.Fatal("replay hid unresolved fsync failure", e)
	}
	a.disk.syncParent = a.disk.root.Sync
	read, batch, e := a.Read(t.Context(), r.ID)
	if e != nil || read.ID != r.ID || read.Status != "verified-not-imported" || len(batch.Rows) != 7 {
		t.Fatal("reconciliation failed", e)
	}
	again, replay, e := receiveFixed(t, a)
	if e != nil || !replay || !reflect.DeepEqual(read, again) || len(archiveEntries(t, dir)) != 2 {
		t.Fatal("reconciliation duplicated originals", e)
	}
}

func TestArchiveDoesNotSweepCrashStagingOrAcceptPartialReceipt(t *testing.T) {
	a, dir := archiveFixture(t)
	orphan := filepath.Join(dir, ".receive-00000000000000000000000000000000")
	if e := os.Mkdir(orphan, 0700); e != nil {
		t.Fatal(e)
	}
	if e := os.WriteFile(filepath.Join(orphan, "facts.csv"), []byte("incomplete crash fixture"), 0600); e != nil {
		t.Fatal(e)
	}
	if _, _, e := a.Read(t.Context(), filepath.Base(orphan)); !errors.Is(e, ErrInvalid) {
		t.Fatal("partial staging readable", e)
	}
	if _, _, e := receiveFixed(t, a); e != nil {
		t.Fatal("orphan blocks unrelated valid input", e)
	}
	if b, e := os.ReadFile(filepath.Join(orphan, "facts.csv")); e != nil || string(b) != "incomplete crash fixture" {
		t.Fatal("swept another attempt's evidence", e)
	}
}

func TestArchiveReadRejectsUnapprovedIDs(t *testing.T) {
	a, _ := archiveFixture(t)
	for _, id := range []string{"", "../outside", strings.Repeat("F", 64), strings.Repeat("a", 63), "receipt.json"} {
		if _, _, e := a.Read(t.Context(), id); !errors.Is(e, ErrInvalid) {
			t.Fatal(id, e)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, e := a.Read(ctx, strings.Repeat("a", 64)); !errors.Is(e, ErrInvalid) {
		t.Fatal("cancelled read", e)
	}
}
