//go:build linux || darwin

package recon

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func dailyArchiveArtifact(t *testing.T) (Permit, string, []byte) {
	t.Helper()
	p, doc := dailyDocument(t)
	body, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	return p, digest(body), body
}
func dailyArtifact(b []byte) Artifact {
	return Artifact{Body: bytes.NewReader(b), Header: http.Header{"Content-Type": {"application/json"}}}
}

func TestDailyArchiveReplayReopenAndLegacySeparation(t *testing.T) {
	a, dir := archiveFixture(t)
	p, sha, body := dailyArchiveArtifact(t)
	r, replay, err := a.ReceiveDaily(t.Context(), p, sha, dailyArtifact(body))
	if err != nil || replay || r.Version != 2 || r.Status != "daily-verified-not-imported" {
		t.Fatal(r, replay, err)
	}
	repeated, replay, err := a.ReceiveDaily(t.Context(), p, sha, dailyArtifact(body))
	if err != nil || !replay || !reflect.DeepEqual(r, repeated) {
		t.Fatal("replay changed receipt", repeated, err)
	}
	_, b, err := a.ReadDaily(t.Context(), r.ID)
	if err != nil || len(b.Rows) != 4 || b.Rows[3].AfterMicro != nil {
		t.Fatal(b, err)
	}
	if _, _, err = a.Read(t.Context(), r.ID); !errors.Is(err, ErrInvalid) {
		t.Fatal("daily companion accepted as legacy monthly source", err)
	}
	if err = a.Close(); err != nil {
		t.Fatal(err)
	}
	a, err = OpenArchive(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	got, b, err := a.ReadDaily(t.Context(), r.ID)
	if err != nil || !reflect.DeepEqual(got, r) || b.SHA256 != sha {
		t.Fatal("disk reopen failed", err)
	}
}

func TestDailyArchiveRefusesTamperForeignFilesAndBusyBeforeRead(t *testing.T) {
	for _, mode := range []string{"bytes", "foreign", "symlink"} {
		t.Run(mode, func(t *testing.T) {
			a, dir := archiveFixture(t)
			p, sha, body := dailyArchiveArtifact(t)
			r, _, err := a.ReceiveDaily(t.Context(), p, sha, dailyArtifact(body))
			if err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(dir, r.ID, "audit.json")
			switch mode {
			case "bytes":
				err = os.WriteFile(path, append(body, '\n'), 0600)
			case "foreign":
				err = os.WriteFile(filepath.Join(dir, r.ID, "extra"), []byte("fixture"), 0600)
			case "symlink":
				err = os.Rename(path, filepath.Join(dir, r.ID, "other"))
				if err == nil {
					err = os.Symlink("other", path)
				}
			}
			if err != nil {
				t.Fatal(err)
			}
			if _, b, err := a.ReadDaily(t.Context(), r.ID); err == nil || len(b.Rows) != 0 {
				t.Fatal("tampered archive exposed amounts", err)
			}
		})
	}
	a, dir := archiveFixture(t)
	p, sha, body := dailyArchiveArtifact(t)
	before := archiveEntries(t, dir)
	reader := &approvedCountReader{}
	f := dailyArtifact(body)
	f.Body = reader
	a.admission <- struct{}{}
	_, _, err := a.ReceiveDaily(t.Context(), p, sha, f)
	<-a.admission
	if !errors.Is(err, ErrArchiveBusy) || reader.reads != 0 {
		t.Fatal("busy admission consumed input", err)
	}
	if _, _, err = a.ReceiveDaily(t.Context(), p, sha, dailyArtifact(append(body, '\n'))); !errors.Is(err, ErrInvalid) {
		t.Fatal("wrong digest accepted", err)
	}
	if !reflect.DeepEqual(before, archiveEntries(t, dir)) {
		t.Fatal("rejected original wrote archive")
	}
}

func TestApprovedDailyPinsScopeOperatorAndReceiptType(t *testing.T) {
	a, _ := archiveFixture(t)
	p, sha, body := dailyArchiveArtifact(t)
	e := ApprovedOriginal{Ref: "fixture-daily", OperatorPerson: "fixture-person", ApprovalRef: "fixture-independent-approval", Permit: p, EvidenceSHA256: sha,
		ValidFrom: time.Now().Unix() - 60, ValidUntil: time.Now().Unix() + 3600}
	r, err := NewApprovedReceiver(a, approvedScope(e), []ApprovedOriginal{e})
	if err != nil {
		t.Fatal(err)
	}
	reader := &approvedCountReader{}
	f := dailyArtifact(body)
	f.Body = reader
	if _, _, err = r.ReceiveDailyOriginal(t.Context(), e.Ref, "not-approved", f); !errors.Is(err, ErrInvalid) || reader.reads != 0 {
		t.Fatal("wrong operator consumed input", err)
	}
	saved, _, err := r.ReceiveDailyOriginal(t.Context(), e.Ref, e.OperatorPerson, dailyArtifact(body))
	if err != nil {
		t.Fatal(err)
	}
	if _, b, err := r.ReadDailyOriginal(t.Context(), e.Ref, e.OperatorPerson, saved.ID); err != nil || len(b.Rows) != 4 {
		t.Fatal(err)
	}
	if _, _, err = r.ReadOriginal(t.Context(), e.Ref, e.OperatorPerson, saved.ID); !errors.Is(err, ErrInvalid) {
		t.Fatal("daily receipt passed monthly path", err)
	}
	if _, _, err = r.ReadDailyOriginal(t.Context(), e.Ref, "other", saved.ID); !errors.Is(err, ErrInvalid) {
		t.Fatal("wrong operator read", err)
	}
}
