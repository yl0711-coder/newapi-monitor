//go:build siteusage_pgtest

package intake

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/archiveio"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/pgstore"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/wirev1"
	"strings"
	"testing"
	"time"
)

func reviewRun(t *testing.T, w *pgstore.Writer, l pgstore.Lease, tr wirev1.Trust, m *memoryS3, fetch time.Duration) (Result, error) {
	rd, e := archiveio.NewReader(m, tr, time.Second)
	pgOK(t, e)
	b := budget()
	b.Fetch = fetch
	b.Round = 10 * time.Second
	b.Discovery = 2 * time.Second
	b.Pending = 4 * time.Second
	b.Audit = 3 * time.Second
	r, e := New(w, rd, tr, b)
	pgOK(t, e)
	return r.Run(t.Context(), l)
}
func reviewState(t *testing.T, db *sql.DB) string {
	var s string
	pgOK(t, db.QueryRowContext(t.Context(), `SELECT concat('events=',(select count(*) from site_usage.events),',receipts=',(select count(*) from site_usage.imports),',blocked=',coalesce((select blocked_reason from site_usage.view_state),'none'),',jobs=',(select string_agg(state,',' order by state) from site_usage.ingest_jobs),',rejects=',(select count(*) from site_usage.ingest_rejections),',conflicts=',(select count(*) from site_usage.ingest_conflicts))`).Scan(&s))
	return s
}
func TestPGIntakeReviewShards(t *testing.T) {
	for _, registered := range []bool{true, false} {
		t.Run(fmt.Sprint(registered), func(t *testing.T) {
			db, w, l, tr := intakePG(t)
			if registered {
				var e error
				tr, e = tr.WithShards(0, 1)
				pgOK(t, e)
			}
			if registered {
				pgExec(t, db, "INSERT INTO site_usage.binding_shards VALUES('aliyun-hk',1,$1,1)", tr.BindingID)
			}
			a := tr
			a.Binding.ShardID = 1
			if registered {
				_, e := w.ScanPosition(t.Context(), l, a)
				pgOK(t, e)
			}
			k1, b1 := syntheticObject(t, tr, 1)
			k2, b2 := syntheticObject(t, a, 2)
			m := &memoryS3{objects: map[string][]byte{k1: b1, k2: b2}, at: time.Unix(1797732000, 0)}
			out, e := reviewRun(t, w, l, tr, m, time.Second)
			t.Log(out, e, reviewState(t, db))
			if registered && (e != nil || out.Inserted != 2) {
				t.Error("registered shard rejected")
			}
			if !registered && (!errors.Is(e, ErrIncomplete) || out.Quarantined != 1 || out.Inserted != 1) {
				t.Error("unregistered control failed")
			}
		})
	}
}
func TestPGIntakeReviewRecurringConflict(t *testing.T) {
	db, w, l, tr := intakePG(t)
	k, data := syntheticObject(t, tr, 1)
	var b wirev1.Batch
	pgOK(t, json.Unmarshal(data, &b))
	b.Records = []wirev1.Record{}
	m := &memoryS3{objects: map[string][]byte{}, at: time.Unix(1797732000, 0)}
	for i, smoke := range []int{1, 2, 1, 2} {
		b.SmokeExcluded = smoke
		body, e := json.Marshal(b)
		pgOK(t, e)
		m.objects[k] = body
		m.at = m.at.Add(time.Second)
		out, e := reviewRun(t, w, l, tr, m, time.Second)
		s := reviewState(t, db)
		t.Log(i, out, e, s)
		if i%2 == 0 {
			pgOK(t, e)
		} else if !errors.Is(e, ErrIncomplete) || out.Quarantined != 1 || !strings.Contains(s, "blocked=ingest_conflict") {
			t.Error("scope not blocked on conflict")
		}
		if i == 2 {
			_, _, e = w.ReviseView(t.Context(), l, pgstore.ViewChange{ID: "review_unblock", Action: "unblock", OwnerRef: "review", ApprovalRef: "review", ExpectedControl: 2})
			pgOK(t, e)
		}
	}
}
func TestPGIntakeReviewReplayClock(t *testing.T) {
	db, w, l, tr := intakePG(t)
	k, data := syntheticObject(t, tr, 1)
	m := &memoryS3{objects: map[string][]byte{k: data}, at: time.Unix(1797732000, 0)}
	rd, e := archiveio.NewReader(m, tr, time.Second)
	pgOK(t, e)
	ctx := t.Context()
	p, e := w.ScanPosition(ctx, l, tr)
	pgOK(t, e)
	page, e := rd.ListPage(ctx, "", 1)
	pgOK(t, e)
	_, e = w.Discover(ctx, l, tr, p, page)
	pgOK(t, e)
	c, e := w.ClaimNextImport(ctx, l, tr, false, time.Minute)
	pgOK(t, e)
	ev, e := rd.Fetch(ctx, archiveio.ObjectRef{Key: k, ETag: "tag"})
	pgOK(t, e)
	proof := pgstore.ImportEvidence{Archive: ev.Archive, ETag: ev.ETag, ObjectVersion: ev.VersionID, ModifiedAt: ev.ModifiedAt}
	_, e = w.Import(ctx, l, c, proof)
	pgOK(t, e)
	pgExec(t, db, "UPDATE site_usage.ingest_jobs SET verified_at=clock_timestamp()-interval '2 hours'")
	o, e := w.Import(ctx, l, c, proof)
	pgOK(t, e)
	_, e = w.ClaimNextImport(ctx, l, tr, true, time.Hour)
	t.Log("replay", o.Replay, "GETs", m.gets, "eligible", e == nil)
	pgOK(t, e)
	if !o.Replay || m.gets != 1 {
		t.Fatal(o, m.gets)
	}
}
