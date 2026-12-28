"""S3 keeps a number of complete backups; nothing else is ever deleted."""
from datetime import datetime, timedelta, timezone
import json, sys, unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import monitor_backup_s3_retention as r

NOW = datetime(2026, 12, 28, 12, tzinfo=timezone.utc)
def put(prefix, days, *names): return [{"Key": prefix + n, "Size": 5, "LastModified": (NOW - timedelta(days=days)).isoformat()} for n in names]
def daily(days, tag="aaaaaaaa", marker=True):
    d = NOW - timedelta(days=days); p = f"daily/{d:%Y-%m-%d}/backup-set-{d:%Y%m%d}-054001.000000000-{tag}/"
    return p, put(p, days, "monitor-main.db.zst", *(["MANIFEST.sha256"] if marker else []))
def release(n, days, marker=True): p = f"releases/monitor-v{n}/{'0' * 24}/"; return p, put(p, days, "m.zst", *(["bundle.json"] if marker else []))


class Retention(unittest.TestCase):
    def go(self, *groups): return r.plan([o for _, g in groups for o in g], NOW)

    def test_counts_days_not_copies(self):
        days = [daily(n) for n in range(20)]; extra = [daily(5, "bbbbbbbb"), daily(0, "cccccccc")]
        remove, kept, _ = self.go(*days, *extra)
        self.assertEqual(len(kept["daily"]), 14)
        self.assertEqual({p[6:16] for p in remove}, {f"{NOW - timedelta(days=n):%Y-%m-%d}" for n in (5, *range(14, 20))})
        self.assertFalse(any("2026-12-28" in p for p in remove))

    def test_a_stopped_job_never_empties_the_bucket(self):
        remove, kept, _ = self.go(*[daily(400 + n) for n in range(14)], *[release(n, 300 + n) for n in range(10)])
        self.assertEqual((remove, len(kept["daily"]), len(kept["releases"])), ({}, 14, 10))

    def test_incomplete_never_counts_and_goes_late(self):
        remove, kept, _ = self.go(*[daily(n) for n in range(3, 17)], daily(1, marker=False), daily(9, "dddddddd", marker=False))
        self.assertEqual(len(kept["daily"]), 14); self.assertEqual([p[-9:-1] for p in remove], ["dddddddd"])
        self.assertEqual(self.go(daily(30, marker=False))[0], {})

    def test_releases_months_and_foreign_prefixes(self):
        months = [(f"monthly/2026-{m:02}/", put(f"monthly/2026-{m:02}/", 360 - 30 * m, "x.zst", "MANIFEST.sha256")) for m in range(1, 12)]
        flat = ("daily/2026-01-01/", put("daily/2026-01-01/", 361, "x.zst", "MANIFEST.sha256"))
        other = [(p, put(p, 900, "x", "MANIFEST.sha256")) for p in ("archive/gift/", "daily/monitor-cold-v1/20261209-1/", "daily/2026-12-18/backup-set-by-hand/", "")]
        remove, kept, left = self.go(*[release(n, 60 - n) for n in range(13)], *months, *[daily(n) for n in range(14)], flat, *other)
        self.assertEqual((len(kept["releases"]), len(kept["monthly"])), (10, 6)); self.assertEqual(sorted(left), sorted(p for p, _ in other))
        self.assertEqual({p.split("/")[1] for p in remove if p.startswith("releases")}, {"monitor-v0", "monitor-v1", "monitor-v2"})
        self.assertIn("daily/2026-01-01/", remove); self.assertEqual(sum(p.startswith("monthly") for p in remove), 5)

    def test_paged_listing_and_marker_removed_first(self):
        objects = [o for _, g in [daily(n) for n in range(16)] for o in g]; calls = []
        def aws(*a):
            calls.append(a)
            if a[1] == "delete-object": return ""
            n = int(a[a.index("--continuation-token") + 1]) if "--continuation-token" in a else 0
            return json.dumps({"Contents": objects[n:n + 7], "IsTruncated": n + 7 < len(objects), "NextContinuationToken": str(n + 7)})
        found = r.listing(aws, "b", "0" * 12); self.assertEqual(found, objects)
        r.apply(aws, "b", "0" * 12, r.plan(found, NOW)[0]); gone = [a[a.index("--key") + 1] for a in calls if a[1] == "delete-object"]
        self.assertEqual(len(gone), 4); self.assertEqual([k.endswith("MANIFEST.sha256") for k in gone], [True, False, True, False])


if __name__ == "__main__":
    unittest.main()
