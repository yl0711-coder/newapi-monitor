//go:build siteusage_pgtest

package pgstore

import (
	"errors"
	"fmt"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/wirev1"
	"testing"
	"time"
)

func TestPGRecurringConflictRevokesPerClaimNotPerDigest(t *testing.T) {
	for _, known := range []bool{true, false} {
		t.Run(fmt.Sprint(known), func(t *testing.T) {
			f, w, l, tr, _ := discoveryFixture(t)
			b := importBatches(t)[0]
			b.SmokeExcluded = 0
			b.Records = b.Records[:1]
			if !known {
				b.Records = []wirev1.Record{}
			}
			var firstRevoke int64
			for i := 0; i < 4; i++ {
				b.SmokeExcluded = i % 2
				if known {
					b.Records[0].Quota = int64(100 + i%2)
				}
				c, ev := discoverImport(t, w, l, tr, testArchive(t, tr, b))
				var e error
				if i == 3 {
					_, e = uncertainImportWriter(t, f).Import(t.Context(), l, c, ev)
					if !errors.Is(e, ErrCommitUnknown) {
						t.Fatal(e)
					}
				} else {
					_, e = w.Import(t.Context(), l, c, ev)
					if i == 1 {
						if !errors.Is(e, ErrImportConflict) {
							t.Fatal(e)
						}
					} else {
						reviewOK(t, e)
					}
				}
				if i%2 == 1 {
					var reason string
					var rev int64
					if known {
						reviewOK(t, f.db.QueryRow("SELECT blocked_reason,revoke_rev FROM site_usage.hour_state").Scan(&reason, &rev))
					} else {
						reviewOK(t, f.db.QueryRow("SELECT blocked_reason,revoke_rev FROM site_usage.view_state").Scan(&reason, &rev))
					}
					if reason != "ingest_conflict" || i == 3 && rev <= firstRevoke {
						t.Fatal(reason, rev, firstRevoke)
					}
					firstRevoke = rev
					// Same completed disposition cannot change anything again.
					_, e = w.Import(t.Context(), l, c, ev)
					if !errors.Is(e, ErrImportJob) {
						t.Fatal(e)
					}
					var actions, proofs int
					reviewOK(t, f.db.QueryRow("SELECT (SELECT count(*) FROM site_usage.conflict_dispositions),(SELECT count(*) FROM site_usage.ingest_conflicts)").Scan(&actions, &proofs))
					if actions != (i+1)/2 || proofs != 1 {
						t.Fatal(actions, proofs)
					}
				}
				if i == 2 {
					if known {
						execSQL(t, f.db, "UPDATE site_usage.hour_state SET blocked_reason=NULL,proof_rev=99")
					} else {
						v, e := viewRevisionRow(t.Context(), f.db, hkScope, false)
						reviewOK(t, e)
						_, _, e = w.ReviseView(t.Context(), l, ViewChange{ID: "resolved", Action: "unblock", ExpectedControl: v.Control, OwnerRef: "review", ApprovalRef: "review"})
						reviewOK(t, e)
					}
				}
			}
			if known {
				var proof *int
				reviewOK(t, f.db.QueryRow("SELECT proof_rev FROM site_usage.hour_state").Scan(&proof))
				if proof != nil {
					t.Fatal(proof)
				}
			}
			rejectSQL(t, w.db, "DELETE FROM site_usage.conflict_dispositions", "42501")
			rejectSQL(t, f.db, "UPDATE site_usage.conflict_dispositions SET observation_rev=observation_rev+1", "23514")
			for _, role := range []string{f.spec.Report, f.spec.Directory, f.spec.Ops} {
				rejectSQL(t, f.client(t, role), "SELECT * FROM site_usage.conflict_dispositions", "42501")
			}
			facts, receipts := rawCounts(t, f)
			want := 0
			if known {
				want = 1
			}
			if facts != want || receipts != 1 {
				t.Fatal(facts, receipts)
			}
		})
	}
}

func TestPGCompletedClaimReplayCannotRefreshVerification(t *testing.T) {
	f, w, l, tr, _ := discoveryFixture(t)
	c, ev := discoverImport(t, w, l, tr, testArchive(t, tr, importBatches(t)[0]))
	first, e := w.Import(t.Context(), l, c, ev)
	reviewOK(t, e)
	execSQL(t, f.db, "UPDATE site_usage.ingest_jobs SET verified_at=clock_timestamp()-interval '2 hours'")
	var before, after time.Time
	var version string
	var input int64
	reviewOK(t, f.db.QueryRow("SELECT verified_at,object_version FROM site_usage.ingest_jobs").Scan(&before, &version))
	reviewOK(t, f.db.QueryRow("SELECT sum(input_rev) FROM site_usage.hour_state").Scan(&input))
	ev.ObjectVersion = "unverified-old-replay"
	r, e := w.Import(t.Context(), l, c, ev)
	reviewOK(t, e)
	var v2 string
	reviewOK(t, f.db.QueryRow("SELECT verified_at,object_version FROM site_usage.ingest_jobs").Scan(&after, &v2))
	if !r.Replay || r.Inserted != 0 || r.Receipt != first.Receipt || !before.Equal(after) || v2 != version {
		t.Fatal(r, before, after, version, v2)
	}
	c, e = w.ClaimNextImport(t.Context(), l, tr, true, time.Hour)
	reviewOK(t, e)
	ev.ObjectVersion = "actual-new-verification"
	r, e = w.Import(t.Context(), l, c, ev)
	reviewOK(t, e)
	reviewOK(t, f.db.QueryRow("SELECT verified_at,object_version FROM site_usage.ingest_jobs").Scan(&after, &v2))
	if !after.After(before) || v2 != ev.ObjectVersion || !r.Replay || r.Inserted != 0 {
		t.Fatal(r, after, v2)
	}
	var input2 int64
	reviewOK(t, f.db.QueryRow("SELECT sum(input_rev) FROM site_usage.hour_state").Scan(&input2))
	if input2 != input {
		t.Fatal(input, input2)
	}
	// A completed claim replay still verifies the immutable receipt digest;
	// an early idempotency return must not silently accept conflicting bytes.
	b := importBatches(t)[0]
	b.Records[0].Quota++
	ev.Archive = testArchive(t, tr, b)
	if _, e = w.Import(t.Context(), l, c, ev); !errors.Is(e, ErrImportConflict) {
		t.Fatal("completed claim ignored conflict", e)
	}
}

func TestPGActualShardCheckedAtCommitAndReconciliation(t *testing.T) {
	f, w, l, tr, _ := discoveryFixture(t)
	var e error
	tr, e = tr.WithShards(0, 1)
	reviewOK(t, e)
	b := importBatches(t)[0]
	b.Binding.ShardID = 1
	v := testArchive(t, tr, b)
	c, ev := discoverImport(t, w, l, tr, v)
	if _, e = w.Import(t.Context(), l, c, ev); !errors.Is(e, wirev1.ErrTrust) {
		t.Fatal("unregistered shard accepted", e)
	}
	if _, e = w.ReconcileImport(t.Context(), l, v); !errors.Is(e, wirev1.ErrTrust) {
		t.Fatal(e)
	}
	facts, receipts := rawCounts(t, f)
	if facts != 0 || receipts != 0 {
		t.Fatal(facts, receipts)
	}
	execSQL(t, f.db, "INSERT INTO site_usage.binding_shards VALUES('aliyun-hk',1,'hk_usage',1)")
	r, e := w.Import(t.Context(), l, c, ev)
	reviewOK(t, e)
	if r.Inserted != 5 {
		t.Fatal(r)
	}
	var shard int
	reviewOK(t, f.db.QueryRow("SELECT shard_id FROM site_usage.imports").Scan(&shard))
	if shard != 1 {
		t.Fatal(shard)
	}
	// Same events in another approved shard are duplicates, not extra charges.
	b.Binding.ShardID = 0
	c, ev = discoverImport(t, w, l, tr, testArchive(t, tr, b))
	r, e = w.Import(t.Context(), l, c, ev)
	reviewOK(t, e)
	if r.Inserted != 0 || r.Receipt.Duplicate != 5 {
		t.Fatal(r)
	}
	execSQL(t, f.db, "UPDATE site_usage.bindings SET state='frozen' WHERE binding_id='hk_usage'")
	if _, e = w.ReconcileImport(t.Context(), l, v); !errors.Is(e, wirev1.ErrTrust) {
		t.Fatal("frozen binding accepted", e)
	}
}

func TestPGConflictDispositionFailureRollsBackWholeRevocation(t *testing.T) {
	f, w, l, tr, _ := discoveryFixture(t)
	b := importBatches(t)[0]
	b.Records = b.Records[:1]
	c, ev := discoverImport(t, w, l, tr, testArchive(t, tr, b))
	_, e := w.Import(t.Context(), l, c, ev)
	reviewOK(t, e)
	b.Records[0].Quota++
	c, ev = discoverImport(t, w, l, tr, testArchive(t, tr, b))
	execSQL(t, f.db, "ALTER TABLE site_usage.conflict_dispositions ADD CONSTRAINT review_fail CHECK(claim_rev<0)")
	_, e = w.Import(t.Context(), l, c, ev)
	if e == nil || errors.Is(e, ErrImportConflict) {
		t.Fatal(e)
	}
	var conflicts, actions int
	var state string
	reviewOK(t, f.db.QueryRow("SELECT (SELECT count(*) FROM site_usage.ingest_conflicts),(SELECT count(*) FROM site_usage.conflict_dispositions),(SELECT state FROM site_usage.ingest_jobs)").Scan(&conflicts, &actions, &state))
	if conflicts != 0 || actions != 0 || state != "in_flight" {
		t.Fatal(conflicts, actions, state)
	}
	execSQL(t, f.db, "ALTER TABLE site_usage.conflict_dispositions DROP CONSTRAINT review_fail")
	_, e = w.Import(t.Context(), l, c, ev)
	if !errors.Is(e, ErrImportConflict) {
		t.Fatal(e)
	}
}
