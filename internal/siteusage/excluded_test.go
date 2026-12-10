package siteusage

import (
	"errors"
	"testing"
)

func TestExcludedRecordIsStoredButNotCounted(t *testing.T) {
	s := openTestStore(t, ":memory:")
	ctx := t.Context()
	internal := Key{HongKongSite, 99}
	if ok, err := s.Exclude(ctx, internal, "内部验收样单", 1); err != nil || !ok {
		t.Fatal(err)
	}
	a := archiveFor(t, "a", "b", event(map[string]any{"source_log_id": 99, "quota": 8}), event(map[string]any{"source_log_id": 1, "quota": 5}))
	rc := mustImport(t, s, a)
	if rc.Imported != 2 || rc.Excluded != 1 {
		t.Fatalf("receipt %+v", rc)
	}
	assertStoreCounts(t, s, 2, 1)
	u := mustUsage(t, s, HongKongSite, testMinute, testMinute+60)
	if u.ConsumptionCount != 1 || u.ConsumeQuota != 5 || u.ObservedMinutes != 1 {
		t.Fatalf("excluded record counted: %+v", u)
	}
	if n, err := s.ExcludedCount(ctx, HongKongSite); err != nil || n != 1 {
		t.Fatalf("excluded count %d %v", n, err)
	}
}

func TestExcludeAfterImportSubtractsAndIncludeRestores(t *testing.T) {
	s := openTestStore(t, ":memory:")
	ctx := t.Context()
	mustImport(t, s, archiveFor(t, "a", "b", event(map[string]any{"source_log_id": 99, "quota": 8}), event(map[string]any{"source_log_id": 1, "quota": 5})))
	before := mustUsage(t, s, HongKongSite, testMinute, testMinute+60)
	if before.ConsumptionCount != 2 || before.ConsumeQuota != 13 || before.PromptTokens != 2048 {
		t.Fatalf("setup %+v", before)
	}
	k := Key{HongKongSite, 99}
	if ok, err := s.Exclude(ctx, k, "内部验收样单", 1); err != nil || !ok {
		t.Fatal(err)
	}
	if ok, err := s.Exclude(ctx, k, "again", 2); err != nil || ok {
		t.Fatal("second exclude changed totals", ok, err)
	}
	u := mustUsage(t, s, HongKongSite, testMinute, testMinute+60)
	if u.ConsumptionCount != 1 || u.ConsumeQuota != 5 || u.PromptTokens != 1024 || u.CacheWriteKnown != 1 {
		t.Fatalf("after exclude %+v", u)
	}
	if ok, err := s.Include(ctx, k); err != nil || !ok {
		t.Fatal(err)
	}
	if ok, err := s.Include(ctx, k); err != nil || ok {
		t.Fatal("second include changed totals", ok, err)
	}
	if after := mustUsage(t, s, HongKongSite, testMinute, testMinute+60); after != before {
		t.Fatalf("include did not restore: %+v vs %+v", after, before)
	}
	// A replayed batch must not re-add an excluded record either.
	_, _ = s.Exclude(ctx, k, "内部验收样单", 3)
	mustImport(t, s, archiveFor(t, "a", "b", event(map[string]any{"source_log_id": 99, "quota": 8}), event(map[string]any{"source_log_id": 1, "quota": 5})))
	if u := mustUsage(t, s, HongKongSite, testMinute, testMinute+60); u.ConsumptionCount != 1 {
		t.Fatalf("replay re-counted excluded record: %+v", u)
	}
}

func TestExcludeRejectsInvalidInput(t *testing.T) {
	s := openTestStore(t, ":memory:")
	for _, c := range []struct {
		k      Key
		reason string
	}{{Key{"other", 1}, "x"}, {Key{HongKongSite, 0}, "x"}, {Key{HongKongSite, 1}, " "}} {
		if _, err := s.Exclude(t.Context(), c.k, c.reason, 1); !errors.Is(err, ErrRecord) {
			t.Fatalf("%+v accepted: %v", c, err)
		}
	}
}
