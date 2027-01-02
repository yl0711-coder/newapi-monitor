"""Synthetic end-to-end tests. OFFSITE_MODULES may point at the installed host modules."""
import hashlib, io, json, os, shutil, sqlite3, subprocess, sys, tempfile, unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), os.environ.get("OFFSITE_MODULES", str(HERE))]
import monitor_backup_bundle as bundle
import monitor_backup_daily as daily
import monitor_backup_receive as receive
try:
    import monitor_offsite_archive as arch, monitor_offsite_host as host
    import monitor_offsite_publish as publisher, monitor_offsite_runtime_set as runtime
except ImportError:
    host = None

NOW = datetime(2026, 12, 26, 6, 10, tzinfo=timezone.utc)


class S3:
    def __init__(self): self.objects, self.fail = {}, False
    def __call__(self, *a):
        o = dict(zip(a[2::1], a[3::1]))
        if self.fail: raise ValueError("AWS put-object rejected the request: Test")
        if a[1] == "list-objects-v2":
            return json.dumps({"Contents": [{"Key": k, "Size": len(v)} for k, v in self.objects.items() if k.startswith(o["--prefix"])]})
        assert o["--key"] not in self.objects
        self.objects[o["--key"]] = Path(o["--body"]).read_bytes()
        return json.dumps({"ChecksumSHA256": o["--checksum-sha256"]})


@unittest.skipIf(host is None, "installed offsite host modules not available")
class Delivery(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp()).resolve(); self.addCleanup(shutil.rmtree, self.tmp)
        for d in ("backup", "state", "monthly", "remote", "referral"): (self.tmp / d).mkdir(mode=0o700)
        db = sqlite3.connect(self.tmp / "monthly/funding.sqlite"); db.execute("create table t(x)"); db.commit(); db.close()
        db = sqlite3.connect(self.tmp / "referral/referral.sqlite"); db.execute("create table agent(name)"); db.execute("insert into agent values('demo')"); db.commit(); db.close()
        wrap = self.tmp / "ssh"
        wrap.write_text(f'#!/bin/sh\nSSH_ORIGINAL_COMMAND="$1" exec {sys.executable} {HERE}/monitor_backup_receive.py {self.tmp}/remote 2\n'); wrap.chmod(0o700)
        self.cfg = dict(state=str(self.tmp / "state"), monthly=str(self.tmp / "monthly"), referral=str(self.tmp / "referral"), bucket="test-bucket", owner="0" * 12, ssh=[str(wrap)])
        self.s3 = S3(); self.root = self.tmp / "backup"

    def make(self, set_id):
        m = {"version": 2, "set_id": set_id}
        for role, prefix in (("main", "monitor"), ("facts", "usage-facts"), ("token_meter", "token-meter")):
            p = self.root / f"{prefix}-{set_id}.db"; db = sqlite3.connect(p); db.execute("create table t(x)")
            db.execute("insert into t values(randomblob(3000000))"); db.commit(); db.close(); raw = p.read_bytes()
            m[role] = {"file": p.name, "bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}
        p = self.root / f"backup-set-{set_id}.json"; p.write_text(json.dumps(m))
        os.utime(p, (daily.set_time(set_id).timestamp(),) * 2); return p

    def run_it(self, **kw):
        daily.run(self.cfg, (host, publisher, runtime, arch), lambda: self.root, self.s3, wait_seconds=0, now=lambda: NOW, **kw)
    def local(self): return sorted(p.name[11:-5] for p in self.root.glob("backup-set-*"))
    def remote(self): return sorted(p.name for p in (self.tmp / "remote/sets").glob("*"))
    def state(self): return sorted(p.name for p in (self.tmp / "state").iterdir() if p.name != "offsite.lock")
    OLD, NEW = "20261222-054926.000000001", "20261226-054000.000000001"

    def test_success_prunes_restores_and_repeats(self):
        self.make(self.OLD); new = self.make(self.NEW); raw = new.read_bytes(); self.run_it()
        self.assertEqual((self.local(), self.remote()), ([], [self.NEW]))
        self.assertEqual(list(self.root.iterdir()), [])
        self.assertEqual(self.state(), ["offsite.ok", "shortterm.ok"])
        names = sorted(k.split("/")[-1] for k in self.s3.objects)
        self.assertEqual(names, ["MANIFEST.sha256", "backup-set.json", "monitor-facts.db.zst", "monitor-main.db.zst", "monitor-token-meter.db.zst", "monthly-statements.tar.zst", "referral.tar.zst"])
        self.assertTrue(all(k.startswith("daily/2026-12-26/") for k in self.s3.objects))
        out = self.tmp / "restored"; runtime.run("unpack", self.tmp / "remote/sets" / self.NEW, out)
        self.assertEqual(raw, (out / new.name).read_bytes())
        # Agent data restored from each target.
        near = self.tmp / "agents"; [sent] = (self.tmp / "remote/referral").iterdir(); bundle.unpack(sent, near)
        far = self.tmp / "far"; far.mkdir(); [f] = [v for k, v in self.s3.objects.items() if k.endswith("referral.tar.zst")]
        (far / "referral.tar").write_bytes(subprocess.run(["zstd", "-q", "-d", "-c"], input=f, stdout=subprocess.PIPE, check=True).stdout)
        for d in (near, far):
            subprocess.run(["tar", "-xf", d / "referral.tar", "-C", d], check=True)
            db = sqlite3.connect(d / "db/referral.sqlite"); self.assertEqual(db.execute("select name from agent").fetchall(), [("demo",)]); db.close()

    def test_receiver_failure_keeps_local_and_still_uploads(self):
        self.make(self.OLD); self.make(self.NEW); self.cfg["ssh"] = ["/bin/false"]
        with self.assertRaisesRegex(ValueError, "short-term"): self.run_it()
        self.assertEqual(self.local(), [self.OLD, self.NEW]); self.assertEqual(self.state(), ["offsite.ok", "shortterm.failed"])

    def test_missing_agent_data_keeps_the_local_set(self):
        self.make(self.NEW); shutil.rmtree(self.tmp / "referral")
        with self.assertRaises(ValueError): self.run_it()
        self.assertEqual(self.local(), [self.NEW]); self.assertEqual(self.state(), ["offsite.failed", "shortterm.failed"])

    def test_s3_failure_keeps_short_term(self):
        self.make(self.NEW); self.s3.fail = True
        with self.assertRaisesRegex(ValueError, "S3"): self.run_it()
        self.assertEqual((self.local(), self.remote()), ([self.NEW], [self.NEW])); self.assertEqual(self.state(), ["offsite.failed", "shortterm.ok"])
        self.s3.fail = False; self.run_it()
        self.assertEqual((self.local(), self.remote()), ([], [self.NEW])); self.assertEqual(self.state(), ["offsite.ok", "shortterm.ok"])

    def test_set_written_during_delivery_is_kept(self):
        self.make(self.NEW); later = "20261226-060000.000000001"; real = daily.to_s3; self.addCleanup(setattr, daily, "to_s3", real)
        def upload(*a): real(*a); self.make(later)
        daily.to_s3 = upload; self.run_it()
        self.assertEqual((self.local(), len(list(self.root.iterdir()))), ([later], 4))

    def test_corrupt_local_member_is_never_accepted(self):
        self.make(self.OLD); self.make(self.NEW); p = self.root / f"token-meter-{self.NEW}.db"
        raw = bytearray(p.read_bytes()); raw[-100] ^= 1; p.write_bytes(raw)
        with self.assertRaises(ValueError): self.run_it()
        self.assertEqual((self.local(), self.remote(), self.s3.objects), ([self.OLD, self.NEW], [], {}))

    def test_receiver_rejects_tamper_and_foreign_requests(self):
        self.make(self.NEW); self.run_it(); (self.tmp / "remote/sets" / self.NEW / "monitor-main.db.zst").write_bytes(b"bad")
        a = [str(self.tmp / "remote"), "2"]
        with self.assertRaises(ValueError): receive.main(a, f"commit {self.NEW}", io.BytesIO())
        for bad in ("", "sh", f"put {self.NEW} ../x", f"commit {self.NEW}; id", f"put ../../x monitor-main.db.zst"):
            with self.assertRaises(ValueError): receive.main(a, bad, io.BytesIO())

    def test_receiver_keeps_newest_two(self):
        for i in (4, 5, 6): self.make(f"202612{20+i}-054000.000000001")
        for i in (4, 5, 6):
            p = self.root / f"backup-set-202612{20+i}-054000.000000001.json"; m, raw, mem = runtime.read_set(p)
            daily.ship(self.cfg["ssh"], p, raw, m, mem)
        self.assertEqual([x[6:8] for x in self.remote()], ["25", "26"])

    def test_pending_backup_postpones_cleanup(self):
        self.make(self.OLD); self.make(self.NEW); (self.root / ".monitor-x.db-1.tmp").touch()
        with self.assertRaisesRegex(ValueError, "local cleanup"): self.run_it()
        self.assertEqual(self.local(), [self.OLD, self.NEW]); self.assertEqual(self.state(), ["offsite.ok", "shortterm.ok"])

    def test_wait_requires_today(self):
        self.make("20261225-233506.000000001"); self.make("20261226-030000.000000001"); t = [NOW]
        def sleep(s): t[0] += timedelta(seconds=s)
        with self.assertRaisesRegex(ValueError, "today"):
            daily.wait_for_today(lambda: self.root, NOW + timedelta(minutes=5), "05:40", now=lambda: t[0], sleep=sleep)
        t[0] = NOW; calls = []
        def root():
            calls.append(1)
            if len(calls) == 1: raise ValueError("Monitor restarting")
            if len(calls) == 3: self.make(self.NEW)
            return self.root
        daily.wait_for_today(root, NOW + timedelta(hours=1), "05:40", now=lambda: t[0], sleep=sleep); self.assertEqual(len(calls), 3)

    def test_set_from_before_the_slot_makes_room_for_todays(self):
        early = "20261226-035134.000000001"; self.make(early); real = daily.wait_for_today; self.addCleanup(setattr, daily, "wait_for_today", real); seen = []
        def wait(*a, **k): seen.append((self.local(), self.remote(), self.state())); self.make(self.NEW)
        daily.wait_for_today = wait; self.cfg["slot"] = "05:40"
        go = lambda: daily.run(self.cfg, (host, publisher, runtime, arch), lambda: self.root, self.s3, wait_seconds=60, now=lambda: NOW)
        go(); self.assertEqual(seen, [([], [early], [])]); self.assertEqual((self.local(), self.remote()), ([], [early, self.NEW]))

    def test_old_set_that_cannot_leave_does_not_stop_todays(self):
        early = "20261226-035134.000000001"; self.make(early); self.s3.fail = True
        real = daily.wait_for_today; self.addCleanup(setattr, daily, "wait_for_today", real); self.cfg["slot"] = "05:40"
        def wait(*a, **k): self.assertEqual((self.local(), self.state()), ([early], [])); self.s3.fail = False; self.make(self.NEW)
        daily.wait_for_today = wait
        daily.run(self.cfg, (host, publisher, runtime, arch), lambda: self.root, self.s3, wait_seconds=60, now=lambda: NOW)
        self.assertEqual((self.local(), self.state()), ([], ["offsite.ok", "shortterm.ok"]))

    def test_old_set_is_left_alone_while_monitor_writes_or_checks(self):
        self.make("20261226-035134.000000001"); self.cfg["slot"] = "05:40"
        go = lambda ok: daily.clear_older(self.cfg, (host, publisher, runtime, arch), lambda: self.root, self.s3, self.tmp / "state", lambda: NOW, lambda p: ok)
        go(False); (self.root / ".token-meter-x.tmp").touch(); go(True); self.assertEqual((len(self.local()), self.remote(), self.s3.objects), (1, [], {}))

    def test_unverified_set_is_not_delivered(self):
        self.make(self.OLD); p = self.make(self.NEW)
        with self.assertRaisesRegex(ValueError, "still being verified"): self.run_it(finished=lambda _: False)
        self.assertEqual((self.local(), self.remote(), self.s3.objects), ([self.OLD, self.NEW], [], {}))
        self.assertEqual(self.state(), ["offsite.failed", "shortterm.failed"])
        with self.assertRaisesRegex(ValueError, "today"):
            daily.wait_for_today(lambda: self.root, NOW, "05:40", finished=lambda _: False, now=lambda: NOW)
        line = 'time=2026-12-26T%s+08:00 level=INFO msg="%s"'
        ok = "Monitor 双库成套在线备份完成"
        for text, want in ((line % ("13:41:00.100", ok), True), (line % ("13:39:00.100", ok), False), ("", False),
                           (line % ("13:41:00.100", "Monitor 双库成套在线备份失败"), False),
                           (line % ("13:41:00.100", "Monitor 双库备份已完成，旧恢复点清理待重试"), True)):
            self.assertIs(daily.monitor_finished(p, lambda since: text), want)

    def test_interrupt_stops_everything(self):
        self.make(self.OLD); self.make(self.NEW); old = daily.ship; self.addCleanup(setattr, daily, "ship", old)
        def stop(*a): raise daily.Interrupted("x")
        daily.ship = stop
        with self.assertRaises(daily.Interrupted): self.run_it()
        self.assertEqual((self.local(), self.s3.objects), ([self.OLD, self.NEW], {})); self.assertEqual(self.state(), ["offsite.failed", "shortterm.failed"])


if __name__ == "__main__": unittest.main()
