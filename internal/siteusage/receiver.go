package siteusage

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"unicode/utf8"
)

const MaxBatchRecords = 500
const MaxBatchBytes = 1 << 20

var ErrBatch = errors.New("invalid site usage batch")

type Binding struct {
	Site     string `json:"site_id"`
	Project  string `json:"project"`
	Logstore string `json:"logstore"`
	ShardID  int64  `json:"shard_id"`
}

// slsProjectName is the SLS project naming rule (lowercase letters, digits and
// hyphens, 3–63 characters). The deployed project comes from configuration and
// is pinned by the seeded checkpoint, which rejects any other binding.
var slsProjectName = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$`)

func (b Binding) valid() bool {
	return b.Site == HongKongSite && slsProjectName.MatchString(b.Project) && b.Logstore == "hk-usage" && b.ShardID >= 0
}

type Envelope struct {
	Kind string
	Body []byte
}

// Cursors are SLS opaque transport positions, NOT a proof that a source-time
// window is complete. Empty pages/smoke may advance transport, never coverage.
type Batch struct {
	SchemaVersion int      `json:"schema_version"`
	Binding       Binding  `json:"binding"`
	FromCursor    string   `json:"from_cursor"`
	ToCursor      string   `json:"to_cursor"`
	SmokeExcluded int      `json:"smoke_excluded"`
	Records       []Record `json:"records"`
}

func Prepare(binding Binding, from, to string, items []Envelope) (Batch, error) {
	if !binding.valid() || !validCursor(from) || !validCursor(to) || len(items) > MaxBatchRecords || (from == to && len(items) > 0) {
		return Batch{}, ErrBatch
	}
	b := Batch{SchemaVersion: 1, Binding: binding, FromCursor: from, ToCursor: to, Records: []Record{}}
	bytes := 0
	for _, item := range items {
		bytes += len(item.Body)
		if bytes > MaxBatchBytes {
			return Batch{}, ErrBatch
		}
		r, smoke, err := Decode(binding.Site, item.Kind, item.Body)
		if err != nil {
			return Batch{}, err
		}
		if smoke {
			b.SmokeExcluded++
			continue
		}
		b.Records = append(b.Records, r)
	}
	return b, nil
}

func validCursor(s string) bool {
	return s != "" && len(s) <= 4096 && utf8.ValidString(s) && !strings.ContainsAny(s, "\x00\r\n")
}

// Sink must durably acknowledge the exact immutable body (including checking
// an already-existing object's digest on retry), not merely queue an upload.
type Sink interface {
	PutVerified(context.Context, string, []byte, string) error
}

// Checkpoints must implement durable compare-and-swap per Binding, checking
// expected generation/cursor and recording batchID. Only an exact replay of
// the last committed batch may acknowledge an already-advanced cursor.
type Checkpoints interface {
	Advance(context.Context, Binding, uint64, string, string, string) error
}

// Receive archives first, then advances only the independent usage cursor.
// Crashes between these operations are safe to replay. This core has no AWS
// clients or schedules and cannot alter the production runtime-log cursor.
func Receive(ctx context.Context, sink Sink, checkpoints Checkpoints, generation uint64, b Batch) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if sink == nil || checkpoints == nil {
		return "", ErrBatch
	}
	a, err := makeArchive(b)
	if err != nil {
		return "", err
	}
	if b.FromCursor == b.ToCursor {
		return "", nil
	} // Idle poll: no archive/checkpoint write.
	if err := sink.PutVerified(ctx, a.key, a.body, a.digest); err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := checkpoints.Advance(ctx, b.Binding, generation, b.FromCursor, b.ToCursor, a.id); err != nil {
		return "", err
	}
	return a.id, nil
}
