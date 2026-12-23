package pgstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"sort"
	"strings"
	"unicode/utf8"

	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/wirev1"
)

var ErrScanInput = errors.New("invalid bounded discovery page")
var ErrScanChanged = errors.New("discovery scan position changed")
var ErrScanConflict = errors.New("discovery revision reused with different page")

type ScanPosition struct {
	Revision, Round int64
	Continuation    string
}
type ScanReceipt struct {
	Position ScanPosition
	Replay   bool
}
type scanChange struct {
	Expected ScanPosition
	Page     su.ArchivePage
	Restart  bool
}

func scanText(s string, max int) bool {
	return len(s) <= max && utf8.ValidString(s) && !strings.ContainsAny(s, "\x00\r\n")
}
func (c scanChange) canonical() (scanChange, error) {
	if c.Expected.Revision < 1 || c.Expected.Revision == math.MaxInt64 || c.Expected.Round < 1 || c.Expected.Round == math.MaxInt64 || !scanText(c.Expected.Continuation, 4096) {
		return c, ErrScanInput
	}
	if c.Restart {
		if c.Expected.Continuation == "" || len(c.Page.Objects) != 0 || c.Page.Next != "" || c.Page.Complete {
			return c, ErrScanInput
		}
		c.Page.Objects = []su.ArchiveCandidate{}
		return c, nil
	}
	if len(c.Page.Objects) > 500 || !scanText(c.Page.Next, 4096) || c.Page.Complete && c.Page.Next != "" || !c.Page.Complete && (c.Page.Next == "" || c.Page.Next == c.Expected.Continuation) {
		return c, ErrScanInput
	}
	c.Page.Objects = append([]su.ArchiveCandidate{}, c.Page.Objects...)
	sort.Slice(c.Page.Objects, func(i, j int) bool { return c.Page.Objects[i].Key < c.Page.Objects[j].Key })
	for i, o := range c.Page.Objects {
		bad := wirev1.BatchIDFromKey(o.Key) == "" || o.Size == 0 || o.Size > wirev1.MaxBatchBytes
		if o.Key == "" || !scanText(o.Key, 2048) || !strings.HasPrefix(o.Key, wirev1.NamespacePrefix) || !scanText(o.ETag, 1024) || o.Size < 0 ||
			o.ModifiedAt.IsZero() || o.ModifiedAt.Year() < 1970 || o.ModifiedAt.Year() > 9999 || o.ModifiedAt.Nanosecond()%1000 != 0 || o.Unexpected != bad ||
			i > 0 && c.Page.Objects[i-1].Key == o.Key {
			return c, ErrScanInput
		}
		c.Page.Objects[i].ModifiedAt = o.ModifiedAt.UTC()
	}
	return c, nil
}

// lockUsageBinding is a fresh registration check under the writer fence, not
// the looser wire-shape validation. No transport/DB call belongs in this gate.
func (w *Writer) lockUsageBinding(ctx context.Context, tx *sql.Tx, t wirev1.Trust) error {
	if t.Validate() != nil || t.Scope != w.scope {
		return wirev1.ErrTrust
	}
	var project, store, bucket, prefix, state, kind string
	var schema int64
	e := tx.QueryRowContext(ctx, "SELECT project,logstore,bucket,prefix,state,kind,schema_ver FROM site_usage.bindings WHERE site_id=$1 AND source_epoch=$2 AND binding_id=$3 FOR SHARE",
		w.scope.SiteID, w.scope.SourceEpoch, t.BindingID).Scan(&project, &store, &bucket, &prefix, &state, &kind, &schema)
	if errors.Is(e, sql.ErrNoRows) {
		return wirev1.ErrTrust
	}
	if e != nil {
		return e
	}
	if project != t.Binding.Project || store != t.Binding.Logstore || bucket != t.Bucket || prefix != t.Prefix || state != "active" || kind != "usage" || schema != 1 {
		return wirev1.ErrTrust
	}
	var shard bool
	e = tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM site_usage.binding_shards WHERE site_id=$1 AND source_epoch=$2 AND binding_id=$3 AND shard_id=$4)",
		w.scope.SiteID, w.scope.SourceEpoch, t.BindingID, t.Binding.ShardID).Scan(&shard)
	if e == nil && !shard {
		return wirev1.ErrTrust
	}
	return e
}

// Decoded shard identity is checked again in the commit transaction, including
// replay/reconciliation. An in-memory approved set never replaces registration.
func (w *Writer) lockArchiveBinding(ctx context.Context, tx *sql.Tx, t wirev1.Trust, b wirev1.Binding) error {
	if !t.Accepts(b) {
		return wirev1.ErrTrust
	}
	t.Binding = b
	return w.lockUsageBinding(ctx, tx, t)
}

func (w *Writer) ScanPosition(ctx context.Context, l Lease, t wirev1.Trust) (ScanPosition, error) {
	var p ScanPosition
	if t.Validate() != nil || t.Scope != w.scope {
		return p, wirev1.ErrTrust
	}
	e := w.withWriterTx(ctx, l, func(ctx context.Context, tx *sql.Tx) error {
		if e := w.lockUsageBinding(ctx, tx, t); e != nil {
			return e
		}
		_, e := tx.ExecContext(ctx, "INSERT INTO site_usage.scan_state(site_id,source_epoch,binding_id) VALUES($1,$2,$3) ON CONFLICT DO NOTHING", w.scope.SiteID, w.scope.SourceEpoch, t.BindingID)
		if e != nil {
			return e
		}
		return tx.QueryRowContext(ctx, "SELECT revision,round,continuation FROM site_usage.scan_state WHERE site_id=$1 AND source_epoch=$2 AND binding_id=$3", w.scope.SiteID, w.scope.SourceEpoch, t.BindingID).Scan(&p.Revision, &p.Round, &p.Continuation)
	})
	if e != nil {
		return ScanPosition{}, e
	}
	return p, nil
}

func (w *Writer) Discover(ctx context.Context, l Lease, t wirev1.Trust, p ScanPosition, page su.ArchivePage) (ScanReceipt, error) {
	return w.commitScan(ctx, l, t, scanChange{Expected: p, Page: page})
}

// RestartScan abandons an expired/failed listing position without claiming the
// abandoned round complete. Jobs already discovered remain intact.
func (w *Writer) RestartScan(ctx context.Context, l Lease, t wirev1.Trust, p ScanPosition) (ScanReceipt, error) {
	return w.commitScan(ctx, l, t, scanChange{Expected: p, Restart: true})
}
func (w *Writer) commitScan(ctx context.Context, l Lease, t wirev1.Trust, c scanChange) (ScanReceipt, error) {
	var result ScanReceipt
	if t.Validate() != nil || t.Scope != w.scope {
		return result, wirev1.ErrTrust
	}
	c, e := c.canonical()
	if e != nil {
		return result, e
	}
	raw, _ := json.Marshal(c)
	digest := sha256.Sum256(raw)
	e = w.withWriterTx(ctx, l, func(ctx context.Context, tx *sql.Tx) error {
		if e := w.lockUsageBinding(ctx, tx, t); e != nil {
			return e
		}
		var current ScanPosition
		e := tx.QueryRowContext(ctx, "SELECT revision,round,continuation FROM site_usage.scan_state WHERE site_id=$1 AND source_epoch=$2 AND binding_id=$3 FOR UPDATE", w.scope.SiteID, w.scope.SourceEpoch, t.BindingID).Scan(&current.Revision, &current.Round, &current.Continuation)
		if errors.Is(e, sql.ErrNoRows) {
			return ErrScanChanged
		}
		if e != nil {
			return e
		}
		var prior, body []byte
		e = tx.QueryRowContext(ctx, "SELECT body_digest,result FROM site_usage.scan_pages WHERE site_id=$1 AND source_epoch=$2 AND binding_id=$3 AND expected_revision=$4", w.scope.SiteID, w.scope.SourceEpoch, t.BindingID, c.Expected.Revision).Scan(&prior, &body)
		if e == nil {
			if !bytes.Equal(prior, digest[:]) {
				return ErrScanConflict
			}
			if json.Unmarshal(body, &result.Position) != nil || result.Position.Revision != c.Expected.Revision+1 {
				return ErrScanConflict
			}
			result.Replay = true
			return nil
		}
		if !errors.Is(e, sql.ErrNoRows) {
			return e
		}
		if current != c.Expected {
			return ErrScanChanged
		}
		for _, obj := range c.Page.Objects {
			if e := observeJob(ctx, tx, t, obj); e != nil {
				return e
			}
			if obj.Unexpected {
				if e := w.rejectObservation(ctx, tx, t.BindingID, obj.Key, "unexpected_object"); e != nil {
					return e
				}
			}
		}
		result.Position, e = advanceScan(ctx, tx, t, c)
		if e != nil {
			return e
		}
		body, e = json.Marshal(result.Position)
		if e != nil {
			return e
		}
		_, e = tx.ExecContext(ctx, "INSERT INTO site_usage.scan_pages(site_id,source_epoch,binding_id,expected_revision,body_digest,result) VALUES($1,$2,$3,$4,$5,$6::jsonb)",
			w.scope.SiteID, w.scope.SourceEpoch, t.BindingID, c.Expected.Revision, digest[:], string(body))
		return e
	})
	if e != nil {
		return ScanReceipt{}, e
	}
	return result, nil
}
