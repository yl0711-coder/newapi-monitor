// Package exportcenter runs customer exports as background tasks: River keeps
// the queue in PostgreSQL, the work is cut into small chunks whose progress is
// saved, and the finished zip is kept in S3 until it expires.
package exportcenter

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"time"
)

var (
	errChunkDamaged = errors.New("stored export chunk is damaged")
	// ErrNotFound also covers tasks of another customer.
	ErrNotFound = errors.New("export task not found")
	ErrTooMany  = errors.New("too many unfinished exports")
	// ErrRevoked stops a task: the customer's access changed.
	ErrRevoked = errors.New("export access changed")
	// ErrMismatch makes the engine read the part again from its start.
	ErrMismatch = errors.New("export part does not match the source")
	// ErrRefused fails a task for good; Refuse adds the reason for the customer.
	ErrRefused = errors.New("export refused")
	errStopped = errors.New("export task is no longer active")
)

type refusal struct{ reason string }

func (r refusal) Error() string      { return r.reason }
func (refusal) Is(target error) bool { return target == ErrRefused }

// Refuse makes an error that ends the task and is shown to the customer.
func Refuse(reason string) error { return refusal{reason} }

// Customer-visible states.
const (
	Queued    = "queued"
	Running   = "running"
	Ready     = "ready"
	Failed    = "failed"
	Cancelled = "cancelled"
	Expired   = "expired"
)

// Chunk is one saved step of an export.
type Chunk struct {
	Key    string
	Size   int64 // uncompressed bytes
	Packed int64 // stored bytes
	CRC    uint32
}

// Request is made from a verified session; Spec is what the source needs to
// read the same rows on every run.
type Request struct {
	GroupID int64
	Kind    string
	Folder  string // in the bucket, and seen in the download address
	Key     string // equal requests share one unfinished task
	Title   string
	Detail  string // the filters in use
	Name    string // of the downloaded file
	Query   string // what the customer asked for, to ask again
	Spec    json.RawMessage
	Parts   []string // file names in the zip, one per day; none for a single small file
	Keep    time.Duration
	// JoinRows: up to this many rows, the parts become one CSV, last part first,
	// instead of a zip. All parts must have the same header line.
	JoinRows int64
}

type Task struct {
	ID         string
	GroupID    int64
	Kind       string
	Title      string
	Detail     string
	Name       string
	Query      string
	Keep       time.Duration // the finished file is deleted after this
	JoinRows   int64
	State      string
	Spec       json.RawMessage
	Parts      []string
	Part       int             // parts finished
	Cursor     json.RawMessage // position inside the current part
	Seq        int             // chunks saved
	Rows       int64
	Bytes      int64
	ObjectKey  string // set from the start
	CreatedAt  time.Time
	FinishedAt *time.Time
	ExpiresAt  *time.Time
	Reason     string // why it failed, for the customer

	// Notes returns the notes of all saved chunks, in order.
	Notes func(context.Context) ([]json.RawMessage, error)
}

// Page is one step read from the source.
type Page struct {
	CSV    []byte
	Rows   int64           // source records read
	Hidden int64           // of these, left out of the file
	Amount int64           // recorded quota of the rows
	Note   json.RawMessage // kept with the chunk, for a later part
	Next   json.RawMessage
	Done   bool // the part ends here
}

type Source interface {
	Authorize(ctx context.Context, t Task) error
	Read(ctx context.Context, t Task) (Page, error)
	// Verify compares a finished part with an independent count of the source.
	Verify(ctx context.Context, t Task, rows, amount int64) error
	// File makes the whole file of a task without parts.
	File(ctx context.Context, t Task) ([]byte, error)
}

type Objects interface {
	// Put stores a file; name is what a browser saves it as, if it is one to download.
	Put(ctx context.Context, key, name string, body io.Reader) error
	Get(ctx context.Context, key string) ([]byte, error)
	Delete(ctx context.Context, key string) error
}
