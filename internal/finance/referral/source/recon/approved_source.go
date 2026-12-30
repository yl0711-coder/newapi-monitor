//go:build unix

package recon

import (
	"bytes"
	"context"
	"io"
	"strings"
	"time"
)

// SourceScope is a separately verified source namespace, not a name inferred
// from a CSV, domain, legacy review or the current service's build.
type SourceScope struct {
	SiteID, SourceEpoch, NamespaceProof string
}

// ApprovedOriginal pins ONE original (or current audit/CSV pair) and an
// operator/time window. It permits only private reception and reading. It is
// never a policy, organization assignment, database adoption or portal grant.
// The trusted startup caller must obtain independent approval and prove the
// namespace/build; this library cannot establish a human's approval.
type ApprovedOriginal struct {
	Ref, OperatorPerson, ApprovalRef string
	Permit                           Permit
	EvidenceSHA256                   string
	ValidFrom, ValidUntil            int64
}

// ApprovedReceiver adds an explicit scoped catalog before the existing private
// archive. It has no network, database, background job or HTTP configuration.
// Public input must never construct its scope, entries or operator identity.
type ApprovedReceiver struct {
	archive *Archive
	entries map[string]ApprovedOriginal
}

// NewApprovedReceiver copies an independently approved private catalog. It
// validates structural bindings, not the truth of its caller's evidence.
// A real runner must still revalidate current staff/approval before each job;
// this component never replaces authorization, revocation or database adoption.
func NewApprovedReceiver(a *Archive, scope SourceScope, entries []ApprovedOriginal) (*ApprovedReceiver, error) {
	if a == nil || !text(scope.SiteID, 80) || !text(scope.SourceEpoch, 80) || !text(scope.NamespaceProof, 160) || len(entries) == 0 || len(entries) > 32 {
		return nil, ErrInvalid
	}
	r := &ApprovedReceiver{archive: a, entries: make(map[string]ApprovedOriginal, len(entries))}
	for _, e := range entries {
		_, _, err := bounds(e.Permit)
		if err != nil || !text(e.Ref, 80) || !text(e.OperatorPerson, 160) || !text(e.ApprovalRef, 160) ||
			e.ValidFrom <= 0 || e.ValidUntil <= e.ValidFrom || e.ValidUntil > 253402300799 ||
			e.Permit.SiteID != scope.SiteID || e.Permit.SourceEpoch != scope.SourceEpoch || e.Permit.NamespaceProof != scope.NamespaceProof ||
			!validDigest(e.Permit.FactsSHA256) || e.Permit.Sequence == 0 && !validDigest(e.EvidenceSHA256) || e.Permit.Sequence > 0 && e.EvidenceSHA256 != "" {
			return nil, ErrInvalid
		}
		if _, exists := r.entries[e.Ref]; exists {
			return nil, ErrInvalid
		}
		r.entries[e.Ref] = e // copy: caller mutations cannot widen this catalog.
	}
	return r, nil
}

func (r *ApprovedReceiver) selected(ctx context.Context, ref, operator string) (ApprovedOriginal, error) {
	if err := ctx.Err(); err != nil {
		return ApprovedOriginal{}, err
	}
	if r == nil || r.archive == nil {
		return ApprovedOriginal{}, ErrInvalid
	}
	e, exists := r.entries[ref]
	now := time.Now().Unix()
	if !exists || operator != e.OperatorPerson || now < e.ValidFrom || now >= e.ValidUntil {
		return ApprovedOriginal{}, ErrInvalid
	}
	return e, nil
}

func approvedReceiptID(e ApprovedOriginal) string {
	return receiptID(Receipt{Permit: e.Permit, FactsSHA256: e.Permit.FactsSHA256, EvidenceSHA256: e.EvidenceSHA256})
}

func readApproved(ctx context.Context, a Artifact, media string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h := a.Header.Values("Content-Type")
	if a.Body == nil || len(h) != 1 || strings.TrimSpace(strings.Split(h[0], ";")[0]) != media {
		return nil, ErrInvalid
	}
	b, err := io.ReadAll(io.LimitReader(archiveReader{ctx: ctx, r: a.Body}, maxBytes+1))
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil {
		return nil, ErrUnavailable
	}
	if len(b) > maxBytes {
		return nil, ErrInvalid
	}
	return b, nil
}

// ReceiveOriginal accepts bounded streams for a preapproved reference only.
// Both raw digests are checked BEFORE writing originals, including same-facts
// different-evidence cases. Archive backpressure precedes reading either stream.
// The stream owner must interrupt a blocked Read on cancellation, as for Archive.
func (r *ApprovedReceiver) ReceiveOriginal(ctx context.Context, ref, operator string, facts Artifact, evidence *Artifact) (Receipt, bool, error) {
	e, err := r.selected(ctx, ref, operator)
	if err != nil {
		return Receipt{}, false, err
	}
	if (e.Permit.Sequence > 0) != (evidence == nil) {
		return Receipt{}, false, ErrInvalid
	}
	ctx, cancel := context.WithDeadline(ctx, time.Unix(e.ValidUntil, 0))
	defer cancel()
	return r.archive.withReceiver(func() (Receipt, bool, error) {
		body, err := readApproved(ctx, facts, "text/csv")
		if err != nil {
			return Receipt{}, false, err
		}
		if digest(body) != e.Permit.FactsSHA256 {
			return Receipt{}, false, ErrInvalid
		}
		facts.Body = bytes.NewReader(body)
		var checked *Artifact
		if evidence != nil {
			b, err := readApproved(ctx, *evidence, "application/json")
			if err != nil {
				return Receipt{}, false, err
			}
			if digest(b) != e.EvidenceSHA256 {
				return Receipt{}, false, ErrInvalid
			}
			checked = &Artifact{Body: bytes.NewReader(b), Header: evidence.Header}
		}
		if _, err = r.selected(ctx, ref, operator); err != nil {
			return Receipt{}, false, err
		}
		return r.archive.receive(ctx, e.Permit, facts, checked)
	})
}

// ReadOriginal revalidates original bytes and the operator/window. A known
// receipt from a different pinned permit, namespace or evidence version is refused.
// The Batch is internal only; real business adoption remains a separate gate.
func (r *ApprovedReceiver) ReadOriginal(ctx context.Context, ref, operator, id string) (Receipt, Batch, error) {
	e, err := r.selected(ctx, ref, operator)
	if err != nil {
		return Receipt{}, Batch{}, err
	}
	if id != approvedReceiptID(e) {
		return Receipt{}, Batch{}, ErrInvalid
	}
	receipt, batch, err := r.archive.Read(ctx, id)
	if err != nil {
		return Receipt{}, Batch{}, err
	}
	if receipt.Permit != e.Permit || receipt.FactsSHA256 != e.Permit.FactsSHA256 || receipt.EvidenceSHA256 != e.EvidenceSHA256 {
		return Receipt{}, Batch{}, ErrInvalid
	}
	if _, err = r.selected(ctx, ref, operator); err != nil {
		return Receipt{}, Batch{}, err
	}
	return receipt, batch, nil
}
