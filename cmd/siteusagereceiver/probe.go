package main

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

// ProbeResult answers "can this runtime identity read hk-usage" without
// writing anything and without returning record content.
type ProbeResult struct {
	Shard    int64          `json:"shard"`
	Pages    int            `json:"pages"`
	Usage    int            `json:"usage"`
	Smoke    int            `json:"smoke"`
	Channels int            `json:"channel_lists"`
	Names    int            `json:"name_lists"`
	Hours    int            `json:"hour_checks"`
	Accounts int            `json:"account_lists"`
	Details  int            `json:"log_details"`
	Invalid  int            `json:"invalid"`
	CaughtUp bool           `json:"caught_up"`
	Expected *ExpectedCheck `json:"expected,omitempty"`
}

// ExpectedCheck reports whether one known source_log_id was seen, its kind,
// how many fields it carried and whether the strict decoder accepted it.
type ExpectedCheck struct {
	SourceLogID int64  `json:"source_log_id"`
	Found       bool   `json:"found"`
	Kind        string `json:"kind,omitempty"`
	Fields      int    `json:"fields,omitempty"`
	Accepted    bool   `json:"accepted"`
}

func probe(ctx context.Context, d deps, ev Event) (any, error) {
	shard, err := shardOf(ev)
	if err != nil || ev.From <= 0 {
		return nil, errEvent
	}
	b := d.binding(shard)
	cursor, err := d.source.CursorAt(ctx, b, ev.From)
	if err != nil {
		return nil, fmt.Errorf("get cursor: %w", err)
	}
	res := ProbeResult{Shard: shard}
	if ev.ExpectSourceLogID > 0 {
		res.Expected = &ExpectedCheck{SourceLogID: ev.ExpectSourceLogID}
	}
	for range maxProbePages {
		if !timeLeft(ctx) {
			return res, nil
		}
		page, err := d.source.PullPage(ctx, b, cursor, siteusage.MaxBatchRecords)
		if err != nil {
			return res, fmt.Errorf("pull page: %w", err)
		}
		if page.NextCursor == cursor {
			res.CaughtUp = true
			return res, nil
		}
		res.Pages++
		for _, e := range page.Records {
			res.count(e)
		}
		cursor = page.NextCursor
	}
	return res, nil
}

func (p *ProbeResult) count(e siteusage.Envelope) {
	if p.countSnapshot(e) {
		return
	}
	_, smoke, err := siteusage.Decode(siteusage.HongKongSite, e.Kind, e.Body)
	switch {
	case err != nil:
		p.Invalid++
	case smoke:
		p.Smoke++
	default:
		p.Usage++
	}
	if p.Expected == nil || p.Expected.Found {
		return
	}
	var fields map[string]json.RawMessage
	var head struct {
		SourceLogID int64 `json:"source_log_id"`
	}
	if json.Unmarshal(e.Body, &fields) != nil || json.Unmarshal(e.Body, &head) != nil || head.SourceLogID != p.Expected.SourceLogID {
		return
	}
	p.Expected.Found, p.Expected.Kind, p.Expected.Fields, p.Expected.Accepted = true, e.Kind, len(fields), err == nil
}

// countSnapshot reports whether the record is a snapshot rather than usage.
func (p *ProbeResult) countSnapshot(e siteusage.Envelope) bool {
	var err error
	var n *int
	switch e.Kind {
	case siteusage.ChannelsKind:
		n = &p.Channels
		_, err = siteusage.DecodeChannels(siteusage.HongKongSite, e.Body)
	case siteusage.NamesKind:
		n = &p.Names
		_, err = siteusage.DecodeNames(siteusage.HongKongSite, e.Body)
	case siteusage.HoursKind:
		n = &p.Hours
		_, err = siteusage.DecodeHours(siteusage.HongKongSite, e.Body)
	case siteusage.AccountsKind:
		n = &p.Accounts
		_, err = siteusage.DecodeAccounts(siteusage.HongKongSite, e.Body)
	case siteusage.DetailsKind:
		n = &p.Details
		_, err = siteusage.DecodeDetails(siteusage.HongKongSite, e.Body)
	default:
		return false
	}
	if err != nil {
		n = &p.Invalid
	}
	*n++
	return true
}
