package siteusage

import (
	"context"
	"errors"
	"fmt"
)

var ErrCheckpoint = errors.New("site usage checkpoint mismatch")

// Page uses an opaque transport cursor; it never certifies event-time coverage.
type Page struct {
	NextCursor string
	Records    []Envelope
}

type Source interface {
	PullPage(ctx context.Context, binding Binding, cursor string, maxRecords int) (Page, error)
}

type CursorState struct {
	Cursor     string
	Generation uint64
}

type ReaderCheckpoint interface {
	Checkpoints
	Read(ctx context.Context, binding Binding) (CursorState, error)
}

type VerifiedArchive interface {
	Sink
	FetchVerified(ctx context.Context, key, digest string) ([]byte, error)
}

type Importer interface {
	ImportArchive(ctx context.Context, key, digest string, body []byte) (ImportReceipt, error)
}

type Pump struct {
	Source     Source
	Checkpoint ReaderCheckpoint
	Archive    VerifiedArchive
	Import     Importer
}

type PullResult struct {
	BatchID string
	Receipt ImportReceipt
}

// Step handles one bounded page. Nothing is started or retried here by
// itself. A failed archive read or database import never acknowledges SLS;
// if import succeeded but cursor acknowledgement failed the next attempt
// can replay safely against the same event identity and batch receipt.
func (p Pump) Step(ctx context.Context, binding Binding) (PullResult, error) {
	if p.Source == nil || p.Checkpoint == nil || p.Archive == nil || p.Import == nil || !binding.valid() {
		return PullResult{}, ErrBatch
	}
	state, err := p.Checkpoint.Read(ctx, binding)
	if err != nil {
		return PullResult{}, fmt.Errorf("read cursor: %w", err)
	}
	page, err := p.Source.PullPage(ctx, binding, state.Cursor, MaxBatchRecords)
	if err != nil {
		return PullResult{}, fmt.Errorf("pull page: %w", err)
	}
	b, err := Prepare(binding, state.Cursor, page.NextCursor, page.Records)
	if err != nil {
		return PullResult{}, fmt.Errorf("validate page: %w", err)
	}
	s := &archiveAndImport{archive: p.Archive, importer: p.Import}
	id, err := Receive(ctx, s, p.Checkpoint, state.Generation, b)
	if err != nil {
		return PullResult{}, err
	}
	return PullResult{BatchID: id, Receipt: s.receipt}, nil
}

type archiveAndImport struct {
	archive  VerifiedArchive
	importer Importer
	receipt  ImportReceipt
}

func (s *archiveAndImport) PutVerified(ctx context.Context, key string, body []byte, digest string) error {
	if err := s.archive.PutVerified(ctx, key, body, digest); err != nil {
		return fmt.Errorf("archive batch: %w", err)
	}
	archived, err := s.archive.FetchVerified(ctx, key, digest)
	if err != nil {
		return fmt.Errorf("verify stored archive: %w", err)
	}
	s.receipt, err = s.importer.ImportArchive(ctx, key, digest, archived)
	if err != nil {
		return fmt.Errorf("import archived batch: %w", err)
	}
	return nil
}
