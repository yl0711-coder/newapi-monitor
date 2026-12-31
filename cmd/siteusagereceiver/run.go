package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

const (
	maxStepsPerShard = 60
	stepReserve      = 12 * time.Second
	maxProbePages    = 20
	maxSeedAge       = 7 * 24 * time.Hour
)

var errEvent = errors.New("invalid receiver event")

// Event is the Lambda payload. A scheduled EventBridge event has no action
// and means "receive". probe and seed are manual, operator-invoked actions.
type Event struct {
	Action            string `json:"action"`
	ShardID           *int64 `json:"shard_id"`
	From              int64  `json:"from"`
	ExpectSourceLogID int64  `json:"expect_source_log_id"`
}

type source interface {
	siteusage.Source
	Shards(context.Context, siteusage.Binding) ([]int64, error)
	CursorAt(context.Context, siteusage.Binding, int64) (string, error)
}

type checkpoint interface {
	siteusage.ReaderCheckpoint
	Seed(context.Context, siteusage.Binding, string) error
}

type deps struct {
	project   string
	source    source
	cursor    checkpoint
	archive   siteusage.VerifiedArchive
	snapshots siteusage.SnapshotSink
	now       func() time.Time
}

func (d deps) binding(shard int64) siteusage.Binding {
	return siteusage.Binding{Site: siteusage.HongKongSite, Project: d.project, Logstore: "hk-usage", ShardID: shard}
}

// ShardResult is logged and returned; it never carries record content.
type ShardResult struct {
	Shard       int64  `json:"shard"`
	Pages       int    `json:"pages"`
	Records     int    `json:"records"`
	Smoke       int    `json:"smoke_excluded"`
	Channels    int    `json:"channel_lists"`
	BadLists    int    `json:"channel_lists_dropped,omitempty"`
	Names       int    `json:"name_lists"`
	BadNames    int    `json:"name_lists_dropped,omitempty"`
	Hours       int    `json:"hour_checks"`
	BadHours    int    `json:"hour_checks_dropped,omitempty"`
	Accounts    int    `json:"account_lists"`
	BadAccounts int    `json:"account_lists_dropped,omitempty"`
	Details     int    `json:"log_details"`
	BadDetails  int    `json:"log_details_dropped,omitempty"`
	CaughtUp    bool   `json:"caught_up"`
	Error       string `json:"error,omitempty"`
}

func handle(ctx context.Context, raw json.RawMessage, d deps) (any, error) {
	var ev Event
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &ev); err != nil {
			return nil, errEvent
		}
	}
	switch ev.Action {
	case "", "receive":
		return receiveAll(ctx, d)
	case "probe":
		return probe(ctx, d, ev)
	case "seed":
		return seed(ctx, d, ev)
	}
	return nil, errEvent
}

func receiveAll(ctx context.Context, d deps) ([]ShardResult, error) {
	shards, err := d.source.Shards(ctx, d.binding(0))
	if err != nil {
		return nil, fmt.Errorf("list shards: %w", err)
	}
	r := siteusage.Receiver{Source: d.source, Checkpoint: d.cursor, Archive: d.archive, Snapshots: d.snapshots}
	out := make([]ShardResult, 0, len(shards))
	failed := false
	for _, id := range shards {
		res := receiveShard(ctx, r, d.binding(id))
		failed = failed || res.Error != ""
		out = append(out, res)
	}
	if failed {
		return out, errors.New("one or more shards failed; their cursors were kept")
	}
	return out, nil
}

func receiveShard(ctx context.Context, r siteusage.Receiver, b siteusage.Binding) ShardResult {
	res := ShardResult{Shard: b.ShardID}
	for range maxStepsPerShard {
		if !timeLeft(ctx) {
			return res
		}
		step, err := r.Step(ctx, b)
		if err != nil {
			res.Error = clip(err.Error())
			return res
		}
		if step.Idle {
			res.CaughtUp = true
			return res
		}
		res.Pages++
		res.Records += step.Records
		res.Smoke += step.SmokeExcluded
		res.Channels += step.Channels
		res.BadLists += step.BadChannels
		res.Names += step.Names
		res.BadNames += step.BadNames
		res.Hours += step.Hours
		res.BadHours += step.BadHours
		res.Accounts += step.Accounts
		res.BadAccounts += step.BadAccounts
		res.Details += step.Details
		res.BadDetails += step.BadDetails
	}
	return res
}

func timeLeft(ctx context.Context) bool {
	deadline, ok := ctx.Deadline()
	return ctx.Err() == nil && (!ok || time.Until(deadline) > stepReserve)
}

func clip(s string) string {
	if len(s) > 300 {
		return s[:300]
	}
	return s
}

func shardOf(ev Event) (int64, error) {
	if ev.ShardID == nil || *ev.ShardID < 0 {
		return 0, errEvent
	}
	return *ev.ShardID, nil
}

// seed sets the first cursor of one shard at an explicit delivery time in
// the last week. It refuses to replace an existing cursor.
func seed(ctx context.Context, d deps, ev Event) (any, error) {
	shard, err := shardOf(ev)
	if err != nil {
		return nil, err
	}
	at := time.Unix(ev.From, 0)
	if ev.From <= 0 || at.After(d.now()) || d.now().Sub(at) > maxSeedAge {
		return nil, errEvent
	}
	b := d.binding(shard)
	cursor, err := d.source.CursorAt(ctx, b, ev.From)
	if err != nil {
		return nil, fmt.Errorf("get cursor: %w", err)
	}
	if err := d.cursor.Seed(ctx, b, cursor); err != nil {
		return nil, fmt.Errorf("seed cursor: %w", err)
	}
	return map[string]any{"seeded_shard": shard, "from": ev.From}, nil
}
