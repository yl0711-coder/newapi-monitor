//go:build unix

package store

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source/recon"
)

func dailyOriginal(t *testing.T, count int) (*recon.Archive, recon.Permit, string) {
	t.Helper()
	path := os.Getenv("FINANCE_DAILY_FIXTURE")
	if path == "" {
		path = filepath.Join("..", "source", "recon", "testdata", "daily-provider-v1.json")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if digest(string(raw)) != "b626f876048d2bdff51995767253fd0593ea04fdea7a5e4a40bb0784b202ee2a" {
		t.Fatal("synthetic provider fixture fingerprint mismatch")
	}
	var doc map[string]any
	if json.Unmarshal(raw, &doc) != nil {
		t.Fatal("fixture JSON")
	}
	doc["site_id"], doc["source_epoch"] = "main", "e1"
	if count > 0 {
		csv := "customer_id,customer,user_id,sales_group,upstream,channel_id,revenue_cny,cost_cny,cost_kind,source,estimate_reason\n" +
			fmt.Sprintf("fixture,source-account-not-public,1,demo,estimate.fixture,1,0.%06d,0.000000,quote_estimate,usage,bill_pending\n", count)
		doc["facts_csv"], doc["facts_sha256"] = csv, digest(csv)
		row := map[string]any{"fact_row_no": 1, "customer_id": "fixture", "user_id": "1", "sales_group": "demo", "upstream": "estimate.fixture", "channel_id": "1", "source": "usage", "cost_kind": "quote_estimate", "estimate_reason": "bill_pending",
			"day": "2026-11-01", "from": int64(1793462400), "to": int64(1793548800), "revenue_micro": "1", "revenue_status": "covered", "cost_before_micro": "0", "cost_after_micro": "0", "cost_status": "estimated", "reasons": []string{"bill_pending"}, "bill_buckets": []any{}}
		rows := make([]any, count)
		for i := range rows {
			rows[i] = row
		}
		doc["rows"], doc["monthly_remainders"] = rows, []any{}
		doc["controls"] = []any{map[string]any{"upstream": "estimate.fixture", "bill_micro": "0", "business_micro": "0", "excluded_micro": "0", "unallocated_micro": "0", "estimated_micro": "0"}}
	}
	raw, err = json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	p := recon.Permit{SiteID: "main", SourceEpoch: "e1", NamespaceProof: "fixture-independent-source", Month: "2026-11", ProducerBuild: "synthetic-v1", ManifestSHA256: strings.Repeat("a", 64), FactsSHA256: doc["facts_sha256"].(string)}
	dir := filepath.Join(t.TempDir(), "originals")
	if err = os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	a, err := recon.OpenArchive(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close() })
	r, _, err := a.ReceiveDaily(bg, p, digest(string(raw)), recon.Artifact{Body: bytes.NewReader(raw), Header: http.Header{"Content-Type": {"application/json"}}})
	if err != nil {
		t.Fatal(err)
	}
	return a, p, r.ID
}

func dailySourceLease(t *testing.T, f *contractFixture, p recon.Permit, id string) Lease {
	t.Helper()
	out, err := f.contracts.EnqueueDaily(bg, f.tokens[101].Token, f.proof(t, 101, ident.Prepare), strings.Repeat("b", 32), "daily-admit", "approved synthetic daily", p, id, 0)
	if err != nil {
		t.Fatal(err)
	}
	l, err := f.s.ClaimRecon(bg, out.Resource, "daily-worker", DailyJobInput(p, id))
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func dailyAuthority(t *testing.T, f *contractFixture) func(context.Context) (func(*sql.Conn) error, error) {
	t.Helper()
	return func(ctx context.Context) (func(*sql.Conn) error, error) {
		p := f.proof(t, 101, ident.Prepare)
		return func(c *sql.Conn) error {
			return f.contracts.RequireAgency(ctx, c, f.tokens[101].Token, p, ident.Prepare, strings.Repeat("b", 32), true)
		}, nil
	}
}

func TestDailySourcePersistentRoundTripAndReplay(t *testing.T) {
	f := contractFixtureAgencies(t, false, ident.Prepare)
	a, p, id := dailyOriginal(t, 0)
	l := dailySourceLease(t, f, p, id)
	if _, err := f.s.DailySnapshot(bg, id); !errors.Is(err, ErrNotFound) {
		t.Fatal("unaccepted source visible", err)
	}
	out, err := f.s.ImportDailySynthetic(bg, a, p, id, l, 0, dailyAuthority(t, f))
	if err != nil || out.Replayed || out.Resource != id {
		t.Fatal(out, err)
	}
	_, expected, err := a.ReadDaily(bg, id)
	if err != nil {
		t.Fatal(err)
	}
	got, err := f.s.DailySnapshot(bg, id)
	if err != nil || !reflect.DeepEqual(expected, got) {
		t.Fatal("stored source differs from original", err)
	}
	out, err = f.s.ImportDailySynthetic(bg, a, p, id, l, 0, dailyAuthority(t, f))
	if err != nil || !out.Replayed || count(t, f.s, "ref_day_fact") != 17 || count(t, f.s, "ref_day_head") != 1 {
		t.Fatal("replay duplicated source", out, err)
	}
	if err = f.s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err := Open(bg, f.options)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	got, err = s.DailySnapshot(bg, id)
	if err != nil || !reflect.DeepEqual(expected, got) {
		t.Fatal("daily facts lost on reopen", err)
	}
	if err = s.write(bg, func(c *sql.Conn) error {
		_, err := c.ExecContext(bg, "UPDATE ref_day_fact SET row_json='{}' WHERE batch_id=?", id)
		return err
	}); err == nil {
		t.Fatal("accepted facts mutable")
	}
}

func TestDailySourceInterruptedChunksTakeoverAndNoPartialRead(t *testing.T) {
	f := contractFixtureAgencies(t, false, ident.Prepare)
	a, p, id := dailyOriginal(t, 1201)
	l := dailySourceLease(t, f, p, id)
	n := 0
	authorize := dailyAuthority(t, f)
	stop := func(ctx context.Context) (func(*sql.Conn) error, error) {
		n++
		if n == 4 {
			return nil, ident.ErrForbidden
		}
		return authorize(ctx)
	}
	if _, err := f.s.ImportDailySynthetic(bg, a, p, id, l, 0, stop); !errors.Is(err, ident.ErrForbidden) {
		t.Fatal("permission loss ignored", err)
	}
	if count(t, f.s, "ref_day_fact") != 501 || count(t, f.s, "ref_day_chunk") != 2 || count(t, f.s, "ref_day_acceptance") != 0 || count(t, f.s, "ref_day_head") != 0 {
		t.Fatal("partial source published")
	}
	if _, err := f.s.DailySnapshot(bg, id); !errors.Is(err, ErrNotFound) {
		t.Fatal("staging visible", err)
	}
	f.s.now = func() time.Time { return time.Unix(l.Until+1, 0) }
	next, err := f.s.ClaimRecon(bg, l.ID, "daily-takeover", DailyJobInput(p, id))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.s.ImportDailySynthetic(bg, a, p, id, l, 0, authorize); !errors.Is(err, ErrConflict) {
		t.Fatal("stale owner wrote", err)
	}
	if _, err = f.s.ImportDailySynthetic(bg, a, p, id, next, 1, authorize); !errors.Is(err, ErrConflict) {
		t.Fatal("changed resume baseline", err)
	}
	if _, err = f.s.ImportDailySynthetic(bg, a, p, id, next, 0, authorize); err != nil {
		t.Fatal(err)
	}
	got, err := f.s.DailySnapshot(bg, id)
	if err != nil || len(got.Rows) != 1201 || len(got.Monthly.Rows) != 1 || count(t, f.s, "ref_day_chunk") != 4 {
		t.Fatal("takeover lost or duplicated rows", err)
	}
}

func TestDailySourceFinalWriteFailuresRemainPrivate(t *testing.T) {
	for _, table := range []string{"ref_day_acceptance", "ref_day_head", "ref_job", "ref_audit", "ref_dedup"} {
		t.Run(table, func(t *testing.T) {
			f := contractFixtureAgencies(t, false, ident.Prepare)
			a, p, id := dailyOriginal(t, 0)
			l := dailySourceLease(t, f, p, id)
			event, when := "INSERT", ""
			if table == "ref_job" {
				event, when = "UPDATE", " WHEN NEW.state='accepted'"
			}
			query := "CREATE TRIGGER fail_daily_commit BEFORE " + event + " ON " + table + when + " BEGIN SELECT RAISE(ABORT,'fixture failure'); END"
			if err := f.s.write(bg, func(c *sql.Conn) error { _, err := c.ExecContext(bg, query); return err }); err != nil {
				t.Fatal(err)
			}
			if _, err := f.s.ImportDailySynthetic(bg, a, p, id, l, 0, dailyAuthority(t, f)); err == nil {
				t.Fatal("failure not injected")
			}
			if count(t, f.s, "ref_day_acceptance") != 0 || count(t, f.s, "ref_day_head") != 0 {
				t.Fatal("partial publication committed")
			}
			if _, err := f.s.DailySnapshot(bg, id); !errors.Is(err, ErrNotFound) {
				t.Fatal("failed source visible", err)
			}
		})
	}
}

func TestDailySourceScopeAndMissingAuthorizationRefused(t *testing.T) {
	f := contractFixtureAgencies(t, false, ident.Prepare)
	a, p, id := dailyOriginal(t, 0)
	l := dailySourceLease(t, f, p, id)
	if _, err := f.s.ImportDailySynthetic(bg, a, p, id, l, 0, nil); !errors.Is(err, ErrInvalid) {
		t.Fatal("nil auth accepted", err)
	}
	if _, err := f.contracts.EnqueueDaily(bg, f.tokens[104].Token, f.proof(t, 104, ident.Prepare), strings.Repeat("b", 32), "outside", "fixture", p, id, 0); err == nil {
		t.Fatal("outside agency admitted")
	}
	wrong := p
	wrong.SourceEpoch = "wrong-epoch"
	if _, err := f.contracts.EnqueueDaily(bg, f.tokens[101].Token, f.proof(t, 101, ident.Prepare), strings.Repeat("b", 32), "wrong", "fixture", wrong, id, 0); !errors.Is(err, ErrInvalid) {
		t.Fatal("wrong namespace admitted", err)
	}
	if count(t, f.s, "ref_day_batch") != 0 {
		t.Fatal("rejected request staged data")
	}
}
