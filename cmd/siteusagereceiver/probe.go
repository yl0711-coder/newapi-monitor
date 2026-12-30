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
	if e.Kind == siteusage.ChannelsKind {
		if _, err := siteusage.DecodeChannels(siteusage.HongKongSite, e.Body); err != nil {
			p.Invalid++
		} else {
			p.Channels++
		}
		return
	}
	if e.Kind == siteusage.NamesKind {
		if _, err := siteusage.DecodeNames(siteusage.HongKongSite, e.Body); err != nil {
			p.Invalid++
		} else {
			p.Names++
		}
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
