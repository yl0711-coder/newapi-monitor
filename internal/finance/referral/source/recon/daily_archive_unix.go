//go:build unix

package recon

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"reflect"

	"golang.org/x/sys/unix"
)

// ReceiveDaily preserves a verified daily ORIGINAL in the existing private
// archive. Version 2 is deliberately incompatible with legacy Read/Import:
// receiving a companion never turns it into an accepted monthly business batch.
// Both digests come from an independent approval, never from the input itself.
func (a *Archive) ReceiveDaily(ctx context.Context, p Permit, originalSHA string, artifact Artifact) (Receipt, bool, error) {
	return a.withReceiver(func() (Receipt, bool, error) {
		body, err := readApproved(ctx, artifact, "application/json")
		if err != nil {
			return Receipt{}, false, err
		}
		batch, err := Daily(ctx, p, originalSHA, Artifact{Body: bytes.NewReader(body), Header: artifact.Header})
		if err != nil {
			return Receipt{}, false, err
		}
		var wire struct {
			Facts string `json:"facts_csv"`
		}
		if json.Unmarshal(body, &wire) != nil {
			return Receipt{}, false, ErrInvalid
		}
		r := Receipt{Version: 2, Status: "daily-verified-not-imported", Permit: p,
			FactsHeader: http.Header{"Content-Type": {"text/csv"}}, EvidenceHeader: http.Header{"Content-Type": {"application/json"}},
			FactsSHA256: p.FactsSHA256, EvidenceSHA256: originalSHA, FactsBytes: int64(len(wire.Facts)), EvidenceBytes: int64(len(body)),
			Rows: len(batch.Monthly.Rows), Users: len(batch.Monthly.Users), Company: len(batch.Monthly.Company), ReceivedAt: a.now().Unix()}
		if r.ReceivedAt <= 0 {
			return Receipt{}, false, ErrInvalid
		}
		r.ID = receiptID(r)
		manifest, err := json.Marshal(r)
		if err != nil || len(manifest) > 16<<10 {
			return Receipt{}, false, ErrInvalid
		}
		stage, err := a.disk.stage()
		if err != nil {
			return Receipt{}, false, err
		}
		defer stage.close()
		for _, item := range []struct {
			name string
			body []byte
		}{{"facts.csv", []byte(wire.Facts)}, {"audit.json", body}, {"receipt.json", manifest}} {
			f, err := stage.create(item.name)
			if err != nil {
				return Receipt{}, false, err
			}
			_, writeErr := f.Write(item.body)
			if writeErr == nil {
				_, writeErr = syncArchiveFile(f)
			}
			closeErr := f.Close()
			if err := errors.Join(writeErr, closeErr); err != nil {
				return Receipt{}, false, err
			}
		}
		if ctx.Err() != nil {
			return Receipt{}, false, ctx.Err()
		}
		exists, err := stage.publish(r.ID)
		if err != nil {
			return Receipt{ID: r.ID}, false, err
		}
		if exists {
			old, _, err := a.disk.readDaily(ctx, r.ID)
			return old, true, err
		}
		return r, false, nil
	})
}

// ReadDaily verifies private paths, exact original bytes, the permit and all
// daily controls again. It is an INTERNAL read and grants no portal access.
func (a *Archive) ReadDaily(ctx context.Context, id string) (Receipt, DailyBatch, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.disk == nil {
		return Receipt{}, DailyBatch{}, ErrArchiveClosed
	}
	select {
	case a.admission <- struct{}{}:
		defer func() { <-a.admission }()
	default:
		return Receipt{}, DailyBatch{}, ErrArchiveBusy
	}
	return a.disk.readDaily(ctx, id)
}

func (d *archiveDisk) readDaily(ctx context.Context, id string) (Receipt, DailyBatch, error) {
	if !validDigest(id) {
		return Receipt{}, DailyBatch{}, ErrInvalid
	}
	if ctx.Err() != nil {
		return Receipt{}, DailyBatch{}, ctx.Err()
	}
	dir, err := archiveOpenAt(int(d.root.Fd()), id, true, unix.O_RDONLY|unix.O_DIRECTORY)
	if err != nil {
		return Receipt{}, DailyBatch{}, err
	}
	defer dir.Close()
	manifest, err := archiveReadFile(dir, "receipt.json", 16<<10)
	if err != nil {
		return Receipt{}, DailyBatch{}, err
	}
	var r Receipt
	decoder := json.NewDecoder(bytes.NewReader(manifest))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&r) != nil {
		return Receipt{}, DailyBatch{}, ErrInvalid
	}
	canonical, _ := json.Marshal(r)
	if !bytes.Equal(canonical, manifest) || r.Version != 2 || r.Status != "daily-verified-not-imported" || r.ID != id || receiptID(r) != id || r.ReceivedAt <= 0 || r.Permit.Sequence != 0 ||
		!reflect.DeepEqual(r.FactsHeader, http.Header{"Content-Type": {"text/csv"}}) || !reflect.DeepEqual(r.EvidenceHeader, http.Header{"Content-Type": {"application/json"}}) {
		return Receipt{}, DailyBatch{}, ErrInvalid
	}
	facts, err := archiveReadFile(dir, "facts.csv", maxBytes)
	if err != nil || int64(len(facts)) != r.FactsBytes || digest(facts) != r.FactsSHA256 || r.FactsSHA256 != r.Permit.FactsSHA256 {
		return Receipt{}, DailyBatch{}, ErrInvalid
	}
	body, err := archiveReadFile(dir, "audit.json", maxBytes)
	if err != nil || int64(len(body)) != r.EvidenceBytes || digest(body) != r.EvidenceSHA256 {
		return Receipt{}, DailyBatch{}, ErrInvalid
	}
	batch, err := Daily(ctx, r.Permit, r.EvidenceSHA256, Artifact{Body: bytes.NewReader(body), Header: r.EvidenceHeader})
	if err != nil || len(batch.Monthly.Rows) != r.Rows || len(batch.Monthly.Users) != r.Users || len(batch.Monthly.Company) != r.Company {
		return Receipt{}, DailyBatch{}, ErrInvalid
	}
	var wire struct {
		Facts string `json:"facts_csv"`
	}
	if json.Unmarshal(body, &wire) != nil || !bytes.Equal([]byte(wire.Facts), facts) {
		return Receipt{}, DailyBatch{}, ErrInvalid
	}
	entries, err := dir.ReadDir(4)
	if err != nil && !errors.Is(err, io.EOF) || len(entries) != 3 {
		return Receipt{}, DailyBatch{}, ErrInvalid
	}
	for _, entry := range entries {
		if entry.Name() != "facts.csv" && entry.Name() != "audit.json" && entry.Name() != "receipt.json" {
			return Receipt{}, DailyBatch{}, ErrInvalid
		}
	}
	if d.syncParent() != nil {
		return Receipt{}, DailyBatch{}, ErrArchiveUnknown
	}
	return r, batch, nil
}
