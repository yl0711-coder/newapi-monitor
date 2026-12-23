package pgstore

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

func testWriterBudget() WriterBudget {
	return WriterBudget{2 * time.Second, 5 * time.Second, 250 * time.Millisecond, 2 * time.Minute}
}

func TestWriterRequiresDedicatedDBScopeAndExplicitBudget(t *testing.T) {
	scope := siteusage.Scope{SiteID: siteusage.HongKongSite, SourceEpoch: 1}
	// No connections are made by the constructor or validation tests.
	db := new(sql.DB)
	if _, err := NewWriter(db, scope, testWriterBudget()); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		db     *sql.DB
		scope  siteusage.Scope
		budget WriterBudget
	}{
		{nil, scope, testWriterBudget()},
		{db, siteusage.Scope{}, testWriterBudget()},
		{db, scope, WriterBudget{}},
		{db, scope, WriterBudget{time.Second, time.Second, 0, time.Minute}},
		{db, scope, WriterBudget{time.Second, time.Second, 2 * time.Second, time.Minute}},
		{db, scope, WriterBudget{time.Second, time.Second, time.Millisecond, time.Second}},
		{db, scope, WriterBudget{time.Second + 1, time.Second, time.Millisecond, time.Minute}},
	} {
		if _, err := NewWriter(tc.db, tc.scope, tc.budget); !errors.Is(err, ErrWriterConfig) {
			t.Fatalf("invalid constructor accepted: %v", err)
		}
	}
}

func TestLeaseValidationRejectsCrossScopeAndMalformedIdentity(t *testing.T) {
	scope := siteusage.Scope{SiteID: siteusage.HongKongSite, SourceEpoch: 1}
	valid := Lease{Scope: scope, Holder: "process-1", Term: 1}
	if err := valid.validate(scope); err != nil {
		t.Fatal(err)
	}
	for _, lease := range []Lease{
		{},
		{Scope: siteusage.Scope{SiteID: siteusage.MainSite, SourceEpoch: 1}, Holder: "p", Term: 1},
		{Scope: siteusage.Scope{SiteID: siteusage.HongKongSite, SourceEpoch: 2}, Holder: "p", Term: 1},
		{Scope: scope, Holder: "p", Term: 0},
		{Scope: scope, Holder: " p", Term: 1},
		{Scope: scope, Holder: "p\x00q", Term: 1},
		{Scope: scope, Holder: "\xff", Term: 1},
		{Scope: scope, Holder: strings.Repeat("x", 129), Term: 1},
	} {
		if err := lease.validate(scope); !errors.Is(err, ErrLeaseInput) {
			t.Fatalf("invalid lease accepted: %v", err)
		}
	}
	w := &Writer{scope: scope, budget: testWriterBudget()}
	for _, ttl := range []time.Duration{0, -time.Second, time.Microsecond, 3 * time.Minute} {
		if w.validTTL(ttl) {
			t.Fatalf("invalid TTL accepted: %v", ttl)
		}
	}
}

func TestWriterOperationsRejectBadInputsBeforeDatabase(t *testing.T) {
	w := &Writer{scope: siteusage.Scope{SiteID: siteusage.HongKongSite, SourceEpoch: 1}, budget: testWriterBudget()}
	ctx := context.Background()
	for _, tc := range []struct {
		holder string
		ttl    time.Duration
	}{{"", time.Minute}, {"ok", 0}, {"ok", time.Microsecond}, {"ok", 3 * time.Minute}} {
		if _, err := w.Acquire(ctx, tc.holder, tc.ttl); !errors.Is(err, ErrLeaseInput) {
			t.Fatal("invalid acquire reached database", err)
		}
	}
	if _, err := w.Renew(ctx, Lease{}, time.Minute); !errors.Is(err, ErrLeaseInput) {
		t.Fatal("invalid renew reached database", err)
	}
	if err := w.Release(ctx, Lease{}); !errors.Is(err, ErrLeaseInput) {
		t.Fatal("invalid release reached database", err)
	}
	lease := Lease{Scope: w.scope, Holder: "worker", Term: 1}
	if err := w.withWriterTx(ctx, lease, nil); !errors.Is(err, ErrLeaseInput) {
		t.Fatal("nil callback reached database", err)
	}
}
