package siteusage

import (
	"context"
	"fmt"
)

// Valid reports whether a binding names the Hong Kong usage logstore with a
// well-formed SLS project. Adapters outside this package use it before I/O.
func (b Binding) Valid() bool { return b.valid() }

// Receiver is the AWS-side half of the intake: pull one bounded page,
// validate it, archive it create-only, read the stored object back, and only
// then advance the receiving cursor. Importing into Monitor is a separate
// reader with its own progress, so a Monitor outage never blocks receiving.
type Receiver struct {
	Source     Source
	Checkpoint ReaderCheckpoint
	Archive    VerifiedArchive
	Snapshots  SnapshotSink // nil refuses pages that carry a snapshot
}

// ReceiveResult describes one step. Idle means SLS had nothing past the
// cursor; no object was written and the cursor did not move.
type ReceiveResult struct {
	BatchID       string
	Records       int
	SmokeExcluded int
	Channels      int // channel snapshots stored from this page
	BadChannels   int // unusable channel snapshots dropped from this page
	Names         int // the same for name snapshots
	BadNames      int
	Idle          bool
}

// Step handles one page. A failure at any point leaves the cursor where it
// was, so the next call pulls the same page again; the archive key is derived
// from the batch content, so a replay finds the identical object.
func (r Receiver) Step(ctx context.Context, binding Binding) (ReceiveResult, error) {
	if r.Source == nil || r.Checkpoint == nil || r.Archive == nil || !binding.valid() {
		return ReceiveResult{}, ErrBatch
	}
	state, err := r.Checkpoint.Read(ctx, binding)
	if err != nil {
		return ReceiveResult{}, fmt.Errorf("read cursor: %w", err)
	}
	page, err := r.Source.PullPage(ctx, binding, state.Cursor, MaxBatchRecords)
	if err != nil {
		return ReceiveResult{}, fmt.Errorf("pull page: %w", err)
	}
	usage, snaps := splitSnapshots(binding.Site, page.Records)
	if len(usage) != len(page.Records) && (r.Snapshots == nil || page.NextCursor == state.Cursor) {
		return ReceiveResult{}, fmt.Errorf("validate page: %w", ErrBatch)
	}
	b, err := Prepare(binding, state.Cursor, page.NextCursor, usage)
	if err != nil {
		return ReceiveResult{}, fmt.Errorf("validate page: %w", err)
	}
	// Stored before the cursor moves; a replay finds the identical objects.
	for _, s := range snaps.channels {
		if err := r.Snapshots.PutChannels(ctx, s); err != nil {
			return ReceiveResult{}, fmt.Errorf("archive channels: %w", err)
		}
	}
	for _, s := range snaps.names {
		if err := r.Snapshots.PutNames(ctx, s); err != nil {
			return ReceiveResult{}, fmt.Errorf("archive names: %w", err)
		}
	}
	res := ReceiveResult{Channels: len(snaps.channels), BadChannels: snaps.badLists, Names: len(snaps.names), BadNames: snaps.badNames,
		Records: len(b.Records), SmokeExcluded: b.SmokeExcluded, Idle: b.FromCursor == b.ToCursor}
	res.BatchID, err = Receive(ctx, readBackSink{r.Archive}, r.Checkpoint, state.Generation, b)
	if err != nil {
		return ReceiveResult{}, err
	}
	return res, nil
}

// readBackSink treats an upload as durable only after the stored bytes were
// fetched again and matched the batch digest.
type readBackSink struct{ archive VerifiedArchive }

func (s readBackSink) PutVerified(ctx context.Context, key string, body []byte, digest string) error {
	if err := s.archive.PutVerified(ctx, key, body, digest); err != nil {
		return fmt.Errorf("archive batch: %w", err)
	}
	if _, err := s.archive.FetchVerified(ctx, key, digest); err != nil {
		return fmt.Errorf("verify stored archive: %w", err)
	}
	return nil
}
