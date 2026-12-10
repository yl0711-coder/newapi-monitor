package monitor

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestGroupGovernancePublicationBound(t *testing.T) {
	report := bytes.Repeat([]byte("r"), 4<<20)
	control := bytes.Repeat([]byte("c"), 12<<20)
	if err := ggCheckPublicationBound(report, control); err != nil {
		t.Fatalf("combined payload at the bound refused: %v", err)
	}
	if err := ggCheckPublicationBound(report, append(control, byte('c'))); err == nil {
		t.Fatal("combined payload above the bound accepted")
	}
	for _, part := range [][]byte{report, control} {
		packed, err := ggPackPublication(part)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := ggUnpackPublication(packed)
		if err != nil || len(raw) != len(part) {
			t.Fatalf("reader refused a part the writer accepted: %v", err)
		}
	}
	over := bytes.Repeat([]byte("x"), ggPublicationMaxBytes+1)
	if err := ggCheckPublicationBound(over, nil); err == nil {
		t.Fatal("oversized report accepted")
	}
	if err := ggCheckPublicationBound(nil, over); err == nil {
		t.Fatal("oversized control accepted")
	}
	packed, _ := ggPackPublication(over)
	if _, err := ggUnpackPublication(packed); err == nil || !strings.Contains(err.Error(), "read") {
		t.Fatalf("reader error must name the read side: %v", err)
	}
}

// Retention runs on its own, so a failing publication no longer stops it.
func TestGroupGovernanceErrorMinuteRetentionIndependentOfPublication(t *testing.T) {
	m := ggPublicationFixture(t)
	now := modelFRTTestNow
	old := now.Unix() - 86400 - 3600
	for i := 0; i < ggErrorMinuteRetentionBatch+5; i++ {
		row := GroupGovernanceErrorMinute{BucketTs: old - int64(i)*60, ChannelID: 1, Grp: "g", Model: "m", Failed: 1}
		if err := m.storeDB.Create(&row).Error; err != nil {
			t.Fatal(err)
		}
	}
	fresh := GroupGovernanceErrorMinute{BucketTs: now.Unix() - 600, ChannelID: 1, Grp: "g", Model: "m", Failed: 1}
	if err := m.storeDB.Create(&fresh).Error; err != nil {
		t.Fatal(err)
	}
	// No publication has ever succeeded here.
	if err := m.pruneGroupGovernanceErrorMinutes(context.Background(), now); err != nil {
		t.Fatal(err)
	}
	var n int64
	m.storeDB.Model(&GroupGovernanceErrorMinute{}).Where("bucket_ts < ?", now.Unix()-86400).Count(&n)
	if n != 5 {
		t.Fatalf("one pass must delete exactly one batch, %d old rows left", n)
	}
	if err := m.pruneGroupGovernanceErrorMinutes(context.Background(), now); err != nil {
		t.Fatal(err)
	}
	m.storeDB.Model(&GroupGovernanceErrorMinute{}).Count(&n)
	if n != 1 {
		t.Fatalf("expected only the fresh row to remain, got %d", n)
	}
}

func TestGroupGovernanceDeferralRecordsCause(t *testing.T) {
	m := ggPublicationFixture(t)
	if err := m.syncGroupGovernanceRealtime(context.Background(), modelFRTTestNow); err != nil {
		t.Fatal(err)
	}
	m.recordGroupGovernanceRealtimeDeferral(context.Background(), modelFRTTestNow.Add(time.Minute),
		errors.New("governance publication write: "+strings.Repeat("长", 400)))
	v, err := loadGGRealtimeView(m.storeDB)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(v.LastError, "governance publication write") || len([]rune(v.LastError)) > 360 {
		t.Fatalf("cause missing or unbounded: %d runes", len([]rune(v.LastError)))
	}
}
