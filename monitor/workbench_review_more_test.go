package monitor

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func TestReviewScale101(t *testing.T) {
	m, _ := wbFixture(t)
	m.cfg.UsageFactsHistorySourceEpoch = "epoch"
	now := acMinute(time.Now().Unix())
	r := rvSave(t, m, acTestRule(), now-1200)
	p := &acErrorProjection{seen: map[int64]bool{}, counts: map[acErrorKey]int{}}
	for customer := 1; customer <= 101; customer++ {
		n := 1
		if customer == 1 {
			n = 5
		}
		for j := 1; j <= n; j++ {
			p.observe(LogChainRow{ID: int64(customer*10 + j), UserID: int64(customer), CreatedAt: now - 60, ModelName: "demo"}, logChainFault{})
		}
	}
	if p.overflow || len(p.counts) != 101 {
		t.Fatalf("invalid fixture overflow=%t groups=%d", p.overflow, len(p.counts))
	}
	m.acPublishErrors(t.Context(), p, sampleMinuteWindow{from: now - 600, to: now}, true)
	for i := 0; i < 3; i++ {
		m.acEvaluate(t.Context(), time.Unix(now+60*int64(i), 0))
	}
	cur, e := acCursorFor(m.storeDB, r)
	rvCheck(t, e)
	if n := rvActive(t, m, r); n != 1 {
		t.Errorf("101 customers, one hit, three evaluations, events=%d status=%s", n, cur.Status)
	}
}
func TestReviewMailAggregation(t *testing.T) {
	m, _ := wbFixture(t)
	now := acMinute(time.Now().Unix())
	r := rvMail(t, m, "errors", now, 465)
	r.Aggregate = 30
	r.Group = "model"
	r = rvSave(t, m, r, now-90)
	sent := 0
	m.acSender = func(_ context.Context, _ AlertConfig, subject, body, id string) error { sent++; return nil }
	b := acBatch{Through: now, Status: "ok"}
	for i := 1; i <= 2; i++ {
		b.Facts = append(b.Facts, acFact{Subject: fmt.Sprintf("用户 7 / model-%d", i), Stamp: now, Through: now, Hit: true})
	}
	rvPub(t, m, r, b, now)
	m.sendDelivery(t.Context(), now+20)
	if sent != 0 {
		t.Fatal("sent before aggregation deadline")
	}
	for i := int64(30); i <= 60; i += 10 {
		m.sendDelivery(t.Context(), now+i)
	}
	if sent != 1 {
		t.Errorf("same rule, scope, customer, receiver and 30s aggregation window, events=%d expected 1 fake message, got %d", rvActive(t, m, r), sent)
	}
}

func TestReviewTokenLatestSealedMinute(t *testing.T) {
	m, _ := wbFixture(t)
	m.cfg.TokenMeterEnabled = true
	m.cfg.UsageFactsHistorySourceEpoch = "epoch"
	minute := acMinute(time.Now().Unix())
	sealed := minute - tokenMeterSealDelay
	for _, task := range []string{"ingest", "assess", "live"} {
		value := sealed
		if task == "live" {
			value = minute
		}
		rvCheck(t, m.storeDB.Create(&TokenMeterState{SourceEpoch: "epoch", Task: task, Through: value, LastSuccess: minute, CoverageFrom: sealed - 3600}).Error)
	}
	d := acTestRule()
	d.Kind = "token"
	for _, sec := range []int64{0, 1, 30, 59} {
		batch := m.acTokens(m.storeDB, d, acCursor{Epoch: "epoch"}, minute+sec, false)
		t.Logf("second=%d latest seal=%d assessed=%d status=%s", sec, acMinute(minute+sec)-tokenMeterSealDelay, batch.Through, batch.Status)
		if batch.Status != "ok" {
			t.Errorf("fully covered latest sealed minute, marked %s at second %d", batch.Status, sec)
		}
	}
}
