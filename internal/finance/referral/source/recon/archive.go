//go:build unix

package recon

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sync"
	"time"
)

var (
	ErrArchiveBusy    = errors.New("Recon archive busy")
	ErrArchiveClosed  = errors.New("Recon archive closed")
	ErrArchiveUnsafe  = errors.New("Recon archive requires private local storage")
	ErrArchiveUnknown = errors.New("Recon archive publication requires reconciliation")
)

// Receipt identifies verified ORIGINALS, not an adopted source head, accepted
// job, accounting entry, commission result or permission to disclose anything.
// It is internal: its permit and response metadata must never reach the portal.
type Receipt struct {
	Version                     int
	ID, Status                  string
	Permit                      Permit
	FactsHeader, EvidenceHeader http.Header
	FactsSHA256, EvidenceSHA256 string
	FactsBytes, EvidenceBytes   int64
	Rows, Users, Company        int
	ReceivedAt                  int64
}

// Archive is a single bounded ORIGINALS receiver. It starts no workers, makes
// no network calls and holds no database lock. Callers must supply an approved
// Permit, bounded/cancellable streams and a dedicated private local directory.
// Neither this object nor the parser proves a human's approval. No public
// request or agent-supplied path is allowed to construct these inputs.
type Archive struct {
	mu        sync.RWMutex
	disk      *archiveDisk
	admission chan struct{}
	now       func() time.Time
}

func OpenArchive(directory string) (*Archive, error) {
	disk, e := openArchiveDisk(directory)
	if e != nil {
		return nil, e
	}
	return &Archive{disk: disk, admission: make(chan struct{}, 1), now: time.Now}, nil
}

func (a *Archive) Close() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.disk == nil {
		return nil
	}
	e := a.disk.close()
	a.disk = nil
	return e
}

func archiveHeaders(h http.Header, evidence bool) http.Header {
	keys := []string{"Content-Type", "X-Recon-Close-Seq", "X-Recon-Facts-SHA256"}
	if evidence {
		keys = []string{"Content-Type", "X-Recon-Audit-Schema", "X-Recon-Basis", "X-Recon-Computed-At", "X-Recon-Facts-SHA256"}
	}
	out := make(http.Header)
	for _, k := range keys {
		if v := h.Values(k); len(v) != 0 {
			out[http.CanonicalHeaderKey(k)] = append([]string(nil), v...)
		}
	}
	return out
}

func receiptID(r Receipt) string {
	// Preserve the namespace proof and independent permit as well as both raw
	// digests. Equal money or equal facts with different evidence is NOT replay.
	b, _ := json.Marshal(struct {
		Permit          Permit
		Facts, Evidence string
	}{r.Permit, r.FactsSHA256, r.EvidenceSHA256})
	return digest(b)
}

type archiveReader struct {
	ctx context.Context
	r   io.Reader
}

func (r archiveReader) Read(p []byte) (int, error) {
	if e := r.ctx.Err(); e != nil {
		return 0, e
	}
	return r.r.Read(p)
}

// Receive validates with the SAME Fixed/Current adapters, fsyncs the originals
// and manifest, then atomically publishes their directory. No partial receipt
// is readable. Fixed inputs reject an extra audit rather than mixing versions.
// A stream blocked inside Read must be interrupted by its owner (for example a
// deadline-bound HTTP response); this wrapper only cancels between reads.
// On ErrArchiveUnknown reconcile using Read(ID); never infer failure or delete
// a published directory. There is no implicit retry, cleanup or head switching.
func (a *Archive) Receive(ctx context.Context, p Permit, facts Artifact, evidence *Artifact) (Receipt, bool, error) {
	return a.withReceiver(func() (Receipt, bool, error) {
		return a.receive(ctx, p, facts, evidence)
	})
}

// Reserve BEFORE opening the source, not just before persisting it. A busy
// archive must not amplify work on Recon, especially for a live calculation.
func (a *Archive) withReceiver(fn func() (Receipt, bool, error)) (Receipt, bool, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.disk == nil {
		return Receipt{}, false, ErrArchiveClosed
	}
	select {
	case a.admission <- struct{}{}:
		defer func() { <-a.admission }()
	default:
		return Receipt{}, false, ErrArchiveBusy
	}
	return fn()
}

func (a *Archive) receive(ctx context.Context, p Permit, facts Artifact, evidence *Artifact) (Receipt, bool, error) {
	if _, _, e := bounds(p); e != nil || ctx.Err() != nil || facts.Body == nil || (p.Sequence > 0) != (evidence == nil) || evidence != nil && evidence.Body == nil {
		return Receipt{}, false, ErrInvalid
	}
	stage, e := a.disk.stage()
	if e != nil {
		return Receipt{}, false, e
	}
	defer stage.close() // Removes only this call's unpublished transient files.
	r := Receipt{Version: 1, Status: "verified-not-imported", Permit: p, FactsHeader: archiveHeaders(facts.Header, false), ReceivedAt: a.now().Unix()}
	if r.ReceivedAt <= 0 {
		return Receipt{}, false, ErrInvalid
	}
	var batch Batch
	f, e := stage.create("facts.csv")
	if e != nil {
		return Receipt{}, false, e
	}
	defer f.Close()
	facts = Artifact{Body: io.TeeReader(archiveReader{ctx, facts.Body}, f), Header: r.FactsHeader}
	if evidence == nil {
		batch, e = Fixed(ctx, p, facts)
	} else {
		var g archiveFile
		g, e = stage.create("audit.json")
		if e != nil {
			return Receipt{}, false, e
		}
		defer g.Close()
		r.EvidenceHeader = archiveHeaders(evidence.Header, true)
		batch, e = Current(ctx, p, facts, Artifact{Body: io.TeeReader(archiveReader{ctx, evidence.Body}, g), Header: r.EvidenceHeader})
		if e == nil {
			r.EvidenceBytes, e = syncArchiveFile(g)
		}
		if e == nil {
			e = g.Close()
		}
	}
	if e != nil {
		return Receipt{}, false, e
	}
	if r.FactsBytes, e = syncArchiveFile(f); e != nil {
		return Receipt{}, false, e
	}
	if e = f.Close(); e != nil {
		return Receipt{}, false, e
	}
	r.FactsSHA256, r.EvidenceSHA256 = batch.FactsSHA256, batch.EvidenceSHA256
	r.Rows, r.Users, r.Company = len(batch.Rows), len(batch.Users), len(batch.Company)
	r.ID = receiptID(r)
	manifest, e := json.Marshal(r)
	if e != nil || len(manifest) > 16<<10 {
		return Receipt{}, false, ErrInvalid
	}
	m, e := stage.create("receipt.json")
	if e != nil {
		return Receipt{}, false, e
	}
	defer m.Close()
	if _, e = m.Write(manifest); e != nil {
		return Receipt{}, false, e
	}
	if _, e = syncArchiveFile(m); e != nil {
		return Receipt{}, false, e
	}
	if e = m.Close(); e != nil {
		return Receipt{}, false, e
	}
	if e = ctx.Err(); e != nil {
		return Receipt{}, false, e
	}
	exists, e := stage.publish(r.ID)
	if e != nil {
		// Return the deterministic ID to reconcile publication, but no amounts.
		return Receipt{ID: r.ID}, false, e
	}
	if exists {
		old, _, e := a.disk.read(ctx, r.ID)
		if e != nil {
			return Receipt{}, false, e
		}
		return old, true, nil
	}
	return r, false, nil
}

// Read revalidates raw bytes and scope; caller receives no stale in-memory
// snapshot. This is an INTERNAL read, not an agent-authorized projection.
func (a *Archive) Read(ctx context.Context, id string) (Receipt, Batch, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.disk == nil {
		return Receipt{}, Batch{}, ErrArchiveClosed
	}
	select {
	case a.admission <- struct{}{}:
		defer func() { <-a.admission }()
	default:
		return Receipt{}, Batch{}, ErrArchiveBusy
	}
	return a.disk.read(ctx, id)
}
