package monitor

import "testing"

func TestTokenMeterAuthoritativeStableDomain(t *testing.T) {
	m, h := financeRetargetFixture(t)
	owner := func(ch int, at int64, want string) {
		t.Helper()
		got, err := m.tokenMeterSupplier(t.Context(), int64(ch), at)
		if err != nil || got != want {
			t.Fatalf("channel %d offset %d owner=%q want %q err=%v", ch, at-h, got, want, err)
		}
	}
	refresh := func(at int64, rows ...ChannelSnap) {
		t.Helper()
		for i := range rows {
			rows[i].UpdatedAt = at
		}
		if err := m.replaceChannelSnapsAuthoritativeContext(t.Context(), rows, at); err != nil {
			t.Fatal(err)
		}
	}
	versions := func(ch int, expected int64) {
		t.Helper()
		var n int64
		if err := m.storeDB.Model(&FinanceChannelDomainPeriod{}).Where("channel_id=? AND from_hour_ts>0", ch).Count(&n).Error; err != nil || n != expected {
			t.Fatalf("effective versions=%d expected %d err=%v", n, expected, err)
		}
	}
	old := ChannelSnap{ID: 59, BaseDomain: "old.example"}
	fresh := ChannelSnap{ID: 77, BaseDomain: "cold.example"}
	refresh(h+3600+20, old)
	owner(59, h+5*3600, "")
	versions(59, 0)
	fingerprint := func() string {
		t.Helper()
		x, e := m.financeReportSourceFingerprintForScope(t.Context(), h, h+5*3600, false)
		if e != nil {
			t.Fatal(e)
		}
		return x
	}
	before := fingerprint()
	m.cfg.TokenMeterEnabled = true
	refresh(h+3600+40, old)
	owner(59, h+2*3600-1, "")
	owner(59, h+2*3600, "old.example")
	versions(59, 1)
	if after := fingerprint(); after != before {
		t.Fatal("same-value attestation changed finance fingerprint")
	}
	refresh(h+2*3600+5, old, fresh)
	owner(77, h+3*3600-1, "")
	owner(77, h+3*3600, "cold.example")
	refresh(h+3*3600+20, old, fresh)
	versions(59, 1)
	versions(77, 1)
	f := tokenMeterWebFixture{m: m}
	reopenTokenMeterHTTPFixture(t, &f)
	m = f.m
	owner(59, h+2*3600, "old.example")
	owner(77, h+3*3600, "cold.example")
	refresh(h+4*3600+21, ChannelSnap{ID: 59, BaseDomain: "new.example"}, fresh)
	owner(59, h+2*3600, "old.example")
	owner(59, h+3*3600, "")
	owner(59, h+5*3600-1, "")
	owner(59, h+5*3600, "new.example")
	versions(59, 3)
	versions(77, 1)
	domains, err := loadFinanceChannelDomains(t.Context(), m.storeDB)
	if err != nil || domains.at(59, h) != "old.example" || domains.at(59, h+3*3600) != financeUnattributedDomain || domains.at(59, h+5*3600) != "new.example" {
		t.Fatal("finance hour attribution changed", err)
	}
	t.Log("authoritative_refresh=true disabled_nonzero_boundaries=0 cold_start_proven_at_next_hour=true stable_repeated_boundaries=1 no_backfill=true reopened=true changed_hour_unknown=true finance_same_value_fingerprint_unchanged=true")
}
