"""Release backups leave the host only as two verified copies."""
import contextlib, hashlib, io, json, os, shutil, sys, tempfile, unittest
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import monitor_backup_bundle as bundle

T, HOUR = 1_800_000_000, 3600
A, B, C = "monitor-v1-a", "monitor-v1-b", "monitor-v1-c"


class S3:
    def __init__(self): self.objects, self.fail, self.lie = {}, False, False
    def __call__(self, *a):
        o = dict(zip(a[2:], a[3:]))
        if self.fail: raise ValueError("AWS put-object rejected the request: AccessDenied")
        if a[1] == "list-objects-v2":
            return json.dumps({"Contents": [{"Key": k, "Size": len(v)} for k, v in self.objects.items() if k.startswith(o["--prefix"])]})
        assert o["--key"] not in self.objects
        self.objects[o["--key"]] = Path(o["--body"]).read_bytes()
        return json.dumps({"ChecksumSHA256": "x" if self.lie else o["--checksum-sha256"]})


class Offload(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp()).resolve(); self.addCleanup(shutil.rmtree, self.tmp)
        for d in ("releases", "backup", "state", "remote"): (self.tmp / d).mkdir(mode=0o700)
        self.root, self.backup = self.tmp / "releases", self.tmp / "backup"
        ssh = self.tmp / "ssh"; ssh.write_text(f'#!/bin/sh\nSSH_ORIGINAL_COMMAND="$1" exec {sys.executable} {HERE}/monitor_backup_receive.py {self.tmp}/remote 3\n'); ssh.chmod(0o700)
        self.ssh, self.s3, self.started, self.now, self.percent = [str(ssh)], S3(), 0, T, 40; self.healthy, self.sheds = True, False

    def write(self, path, raw):
        path.parent.mkdir(parents=True, exist_ok=True); path.write_bytes(raw)
        return {"bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}

    def make(self, name, n, verified=True):
        d, pin = self.root / name, f"pre-migrate-20261227-00000{n}.000000000"
        m = {f: self.write(d / "cold-backup" / f, os.urandom(300000)) for f in ("data/token-meter.db", "evidence/nginx-evidence.db", "monthly/capture/capture.sqlite")}
        (d / "cold-backup/manifest.json").write_text(json.dumps(m)); (d / "switched.json").write_text(json.dumps({"at": T + n * HOUR, "pin": pin})); (d / "baseline.json").write_text(json.dumps({"candidate": name})); self.now = T + n * HOUR + 1900
        s = [dict(role=r, snapshot_file=f, size_bytes=x["bytes"], file_sha256=x["sha256"]) for r, f in (("main", "monitor.db"), ("facts", "usage-facts.db")) for x in [self.write(self.backup / pin / f, os.urandom(300000))]]
        raw = json.dumps({"stores": s}).encode(); self.write(self.backup / pin / "manifest.json", raw)
        (self.backup / pin / "READY").write_text("sha256:" + hashlib.sha256(raw).hexdigest())
        if verified: self.verify(pin)
        for p in self.backup.glob(".pre-migration-plan-*"): p.unlink()
        (self.backup / ".pre-migration-plan-x.json").write_text(json.dumps({"snapshot_dir": pin}))
        return d, pin

    def verify(self, pin, status="passed"): (self.backup / f".pre-migrate-verification-{pin}.json").write_text(json.dumps({"snapshot_dir": pin, "status": status}))
    def go(self, is_open=lambda p: False, may_deliver=True):
        with contextlib.redirect_stdout(io.StringIO()):
            return bundle.offload(self.root, self.backup, self.tmp / "state", lambda p: bundle.Bucket(self.s3, "b", "0" * 12, p), lambda image: self.started,
                                  lambda: None, ssh=self.ssh, is_open=is_open, now=lambda: self.now, percent=lambda p: self.percent, may_deliver=may_deliver, healthy=lambda: self.healthy, sheds=lambda: self.sheds)
    def settle(self, n): self.now = T + n * HOUR + bundle.OBSERVE_SECONDS + 60
    def pins(self): return sorted(p.name[-11] for p in self.backup.glob("pre-migrate-*"))
    def cold(self, name): return sorted(p.name for p in (self.root / name / "cold-backup").rglob("*") if p.is_file())
    def remote(self): return sorted(p.name for p in (self.tmp / "remote/release").glob("*"))
    FULL = ["capture.sqlite", "manifest.json", "nginx-evidence.db", "token-meter.db"]

    NONE = ["manifest.json"]

    def test_observed_release_leaves_nothing_but_the_current_snapshot(self):
        a, pa = self.make(A, 1); self.assertIn("observing", self.go()); self.assertEqual((self.cold(A), self.remote()), (self.FULL, [A]))
        self.settle(1); self.assertIn(A, self.go()); self.assertEqual((self.cold(A), self.pins()), (self.NONE, ["1"]))
        self.assertFalse((a / "retired.json").exists()); self.assertIn("none", self.go())
        n = len(self.s3.objects); self.make(B, 9); self.go(); self.assertEqual((self.cold(B), self.pins()), (self.FULL, ["9"])); self.assertTrue((a / "retired.json").exists())
        self.assertGreater(len(self.s3.objects), n)

    def test_labelled_image_keeps_only_the_record_of_its_snapshot(self):
        a, pa = self.make(A, 1); snap = self.backup / pa; self.sheds = True; self.go(); self.assertTrue((snap / "monitor.db").exists())
        self.settle(1)
        with self.assertRaises(ValueError): self.go(is_open=lambda p: True)
        self.assertFalse((snap / "OFFLOADED").exists()); self.assertEqual(self.cold(A), self.FULL)
        self.assertIn(A, self.go()); self.assertEqual(sorted(p.name for p in snap.iterdir()), ["OFFLOADED", "READY", "manifest.json"])
        self.assertEqual(json.loads((snap / "OFFLOADED").read_text()), {"format_version": 1, "snapshot_dir": pa, "manifest_sha256": hashlib.sha256((snap / "manifest.json").read_bytes()).hexdigest()})
        self.assertEqual(((snap / "OFFLOADED").stat().st_uid, (snap / "OFFLOADED").stat().st_mode & 0o777), (snap.stat().st_uid, 0o600))
        self.assertTrue((a / "retired.json").exists()); self.assertIn("none", self.go())

    def test_current_snapshot_stays_until_its_release_is_stable(self):
        # 16 was never stable, so its directory is the way back and 17 is delivered first.
        self.sheds = True; self.make(B, 1); self.go(); a, pa = self.make(C, 4); snap = self.backup / pa
        for self.percent in (40, 75):
            self.go(); self.assertTrue((snap / "monitor.db").exists()); self.assertFalse((snap / "OFFLOADED").exists())
        self.percent = 40; self.settle(4); self.go(); self.assertFalse((snap / "monitor.db").exists()); self.assertTrue((snap / "OFFLOADED").exists())

    def test_snapshot_kept_by_an_old_image_goes_after_the_upgrade(self):
        a, pa = self.make(A, 1); self.settle(1); self.go(); self.assertTrue((self.backup / pa / "monitor.db").exists())
        self.make(B, 9); self.sheds = True; self.go(); self.assertFalse((self.backup / pa).exists()); self.settle(9); self.go()
        self.assertEqual(self.pins(), ["9"]); self.assertEqual(len(list(self.backup.glob("pre-migrate-*/*.db"))), 0)

    def test_unstable_version_never_replaces_the_stable_rollback(self):
        # 8 was stable. The directory of 11 holds the data 8 left, that of 12 the data 11 left.
        self.make(A, 1); self.settle(1); self.go(); self.make(B, 8); self.go(); self.make(C, 9); self.go()
        self.assertEqual((self.cold(B), self.cold(C), self.remote()), (self.FULL, self.NONE, [A, B, C])); self.assertEqual(self.pins(), ["8", "9"])
        self.settle(9); self.go(); self.assertEqual((self.cold(B), self.cold(C), self.pins()), (self.NONE, self.NONE, ["9"]))

    def test_release_emptied_by_hand_is_not_the_rollback(self):
        a, _ = self.make(A, 1); [p.unlink() for p in (a / "cold-backup").rglob("*") if p.is_file() and p.name != "manifest.json"]
        self.make(B, 2); self.make(C, 3); self.go(); self.assertEqual((self.cold(B), self.cold(C)), (self.FULL, self.NONE))

    def test_stable_version_becomes_the_new_rollback(self):
        self.make(A, 1); self.settle(1); self.go(); self.make(B, 2); self.settle(2); self.go(); self.make(C, 9); self.go()
        self.assertEqual((self.cold(B), self.cold(C), self.pins()), (self.NONE, self.FULL, ["9"]))

    def test_restart_failure_or_hold_prolongs_observation(self):
        self.make(A, 1); self.go(); self.started = T + 3 * HOUR; self.settle(1); self.assertIn("observing", self.go())
        self.started = None; self.settle(3); self.assertIn("observing", self.go())
        self.started = T; self.now += 60; self.assertIn("observing", self.go())
        self.now += bundle.OBSERVE_SECONDS; (self.root / bundle.HOLD).touch(); self.assertIn("observing", self.go()); self.assertEqual(self.cold(A), self.FULL)
        (self.root / bundle.HOLD).unlink(); self.assertIn("stable", self.go()); self.assertEqual(self.cold(A), self.NONE)

    def test_full_disk_removes_delivered_copies_only(self):
        self.make(A, 1); self.percent = 75; ok, self.ssh = self.ssh, ["/bin/false"]
        with self.assertRaises(bundle.ERRORS): self.go()
        self.assertEqual(self.cold(A), self.FULL); self.ssh = ok
        self.percent = 40; self.go(); self.assertEqual(self.cold(A), self.FULL)
        self.make(B, 2); self.percent, self.ssh = 75, ["/bin/false"]  # the way back stays while its copy is unconfirmed
        with self.assertRaises(bundle.ERRORS): self.go()
        self.assertEqual((self.cold(A), self.cold(B)), (self.FULL, self.FULL)); self.ssh = ok; self.s3.fail = True  # B fails, A still leaves
        with self.assertRaises(bundle.ERRORS): self.go()
        self.assertEqual((self.cold(A), self.cold(B)), (self.NONE, self.FULL)); self.s3.fail = False; self.go(); self.assertEqual((self.cold(B), self.pins()), (self.NONE, ["2"]))

    def test_full_disk_keeps_the_way_back_if_its_copy_was_rotated_out(self):
        self.make(A, 1); self.go(); shutil.rmtree(self.tmp / "remote/release" / A); self.percent = 75; self.go(); self.assertEqual(self.cold(A), self.FULL)

    def test_rolled_back_release_is_delivered_but_never_stable(self):
        self.make(A, 1); self.started = None; self.go(); self.assertEqual(self.remote(), [])
        self.healthy = False; self.settle(1)
        with self.assertRaises(ValueError): self.go()
        self.healthy = True; self.assertIn("observing", self.go()); self.assertEqual((self.remote(), self.cold(A)), ([A], self.FULL))

    def test_marker_on_a_full_disk_does_not_stop_the_cleanup(self):
        self.make(A, 1); self.go(); self.settle(1); real = bundle.write_record
        def full(path, value):
            if path.name == "stable.json": raise OSError(28, "No space left on device")
            real(path, value)
        bundle.write_record = full; self.addCleanup(setattr, bundle, "write_record", real)
        self.go(); self.assertEqual(self.cold(A), self.NONE)

    def test_hot_delivery_attempts_are_limited_per_set(self):
        state = self.tmp / "state"; self.assertEqual([bundle.may_retry(state, "x") for _ in range(5)], [True] * 3 + [False] * 2); self.assertTrue(bundle.may_retry(state, "y"))

    def orphan(self, n, **extra):
        pin = f"pre-migrate-20261227-00000{n}.500000000"
        for f in ("monitor.db", "usage-facts.db", "manifest.json", "READY", *extra): self.write(self.backup / pin / f, b"x" * 1000)
        self.verify(pin); return self.backup / pin

    def test_snapshot_of_a_failed_release_goes_after_the_next_stable_one(self):
        self.make(A, 1); old, later = self.orphan(1), self.orphan(3); self.make(B, 2); self.go(); self.assertTrue(old.exists())
        self.settle(2); self.s3.fail = True; self.go(); self.assertFalse(old.exists())  # everything was delivered before
        self.assertFalse((self.backup / f".pre-migrate-verification-{old.name}.json").exists()); self.assertTrue((later / "monitor.db").exists()); self.assertIn("2", self.pins())

    def test_failed_release_snapshot_stays_while_anything_is_unclear(self):
        self.make(A, 1); old = self.orphan(1); self.make(B, 2); self.settle(2); self.s3.fail = True
        with self.assertRaises(bundle.ERRORS): self.go()
        self.assertTrue((old / "monitor.db").exists()); self.s3.fail = False
        odd = old / "note.txt"; odd.touch()
        with self.assertRaisesRegex(ValueError, "unexpected files"): self.go()
        self.assertTrue((old / "monitor.db").exists()); odd.unlink()
        (self.root / "hand-made").mkdir(); note = self.root / "hand-made/switched.json"; note.write_text(json.dumps({"snapshot": old.name}))
        self.go(); self.assertTrue((old / "monitor.db").exists()); note.unlink()
        with self.assertRaisesRegex(ValueError, "in use"): self.go(is_open=lambda p: True)
        self.assertTrue((old / "monitor.db").exists()); self.assertIn(old.name, self.go()); self.assertFalse(old.exists())

    def test_short_receiver_space_is_noted_until_it_is_back(self):
        state = self.tmp / "state"; note = state / "receiver.low"; real = bundle.request; self.addCleanup(setattr, bundle, "request", real)
        reply = {"room": 5, "need": 6}; bundle.request = lambda *a, **k: reply
        with contextlib.redirect_stdout(io.StringIO()):
            bundle.check_receiver(state, []); self.assertEqual(json.loads(note.read_text()), reply)
            bundle.request = real; bundle.check_receiver(state, ["/bin/false"]); self.assertTrue(note.exists())
            bundle.request = lambda *a, **k: {"room": 6, "need": 6}; bundle.check_receiver(state, []); self.assertFalse(note.exists())

    def test_receiver_reports_its_space(self):
        self.make(A, 1); self.go(); got = bundle.request(self.ssh, "space", stdin=-3)
        size = sum(f.stat().st_size for f in (self.tmp / "remote/release" / A).iterdir())
        self.assertEqual(got["need"], size * 5 // 4); self.assertGreaterEqual(got["room"], 0)

    def run_main(self, busy="inactive", hour=9, fail=False):
        """The real run(), with the host modules, systemd, docker and the clock replaced."""
        from types import ModuleType
        from unittest import mock
        state = self.tmp / "state"; (self.root / ".deployment.lock").touch(); cfg = self.tmp / "cfg.json"
        cfg.write_text(json.dumps(dict(modules=str(self.tmp), state=str(state), releases=str(self.root), aws="aws", bucket="b", owner="0" * 12, ssh=self.ssh)))
        host, routes = ModuleType("monitor_offsite_host"), ModuleType("monitor_release_routes")
        host.verified_state, host.release_journal, host.guard_space = (lambda p: p), (lambda s: None), (lambda *a: None)
        host.exclusive, host.receipt = (lambda s: contextlib.nullcontext()), (lambda s, n: (s / n).write_text("1"))
        routes.inspect = lambda n: ({"State": {"Status": "running", "Health": {"Status": "healthy"}, "StartedAt": "2027-01-02T02:00:00"}, "Config": {"Image": A, "Labels": {}}},)
        routes.check = lambda *a: (self.backup, 2); real = bundle.subprocess.run
        def sub(args, **kw): return mock.Mock(stdout=busy + "\n") if args[0] == "systemctl" else real(args, **kw)
        clock = mock.Mock(wraps=datetime); clock.now = lambda tz: datetime(2027, 1, 2, hour, 35, tzinfo=timezone.utc)
        def work(*a, **k):
            if fail: raise ValueError("receiver full")
            return "ok"
        with mock.patch.dict(sys.modules, {"monitor_offsite_host": host, "monitor_release_routes": routes}), mock.patch.object(bundle.subprocess, "run", sub), \
                mock.patch.object(bundle, "datetime", clock), mock.patch.object(bundle, "offload", work), mock.patch.object(bundle.time, "time", lambda: self.now), \
                contextlib.redirect_stdout(io.StringIO()):
            bundle.run(cfg)
        return self.receipts()
    def receipts(self): return sorted(p.name for p in (self.tmp / "state").glob("release.*"))

    def test_giving_way_does_not_clear_a_reported_failure(self):
        d, _ = self.make(A, 1)
        with self.assertRaises(ValueError): self.run_main(fail=True)
        self.assertEqual(self.run_main(hour=5), ["release.failed"])                      # daily window, still here
        self.assertEqual(self.run_main(busy="activating"), ["release.failed"])
        (d / "offloaded.json").write_text("{}"); self.assertEqual(self.run_main(), ["release.ok"])

    def test_waiting_for_the_daily_backup_is_not_endless(self):
        self.make(A, 1); self.assertEqual(self.run_main(busy="activating"), []); self.now = T + HOUR + bundle.STALLED_SECONDS
        with self.assertRaisesRegex(ValueError, "still not delivered"): self.run_main(busy="activating")
        self.assertEqual(self.receipts(), ["release.failed"])

    def test_any_failure_keeps_everything(self):
        self.make(A, 1); self.settle(1); ok = self.ssh
        for change in ("s3", "checksum", "ssh"):
            self.s3.fail, self.s3.lie, self.ssh = change == "s3", change == "checksum", ["/bin/false"] if change == "ssh" else ok
            with self.assertRaises(bundle.ERRORS): self.go()
            self.assertEqual((self.cold(A), self.pins(), list((self.tmp / "state").iterdir())), (self.FULL, ["1"], []))
        self.s3 = S3(); self.ssh = ok
        with self.assertRaisesRegex(ValueError, "in use"): self.go(is_open=lambda p: True)
        self.assertEqual(self.cold(A), self.FULL); self.go(); self.assertEqual(self.cold(A), self.NONE)

    def test_damaged_local_file_is_never_accepted_or_removed(self):
        a, _ = self.make(A, 1); self.settle(1); p = a / "cold-backup/data/token-meter.db"; raw = bytearray(p.read_bytes()); raw[1000] ^= 1; p.write_bytes(raw)
        with self.assertRaisesRegex(ValueError, "does not match"): self.go()
        self.assertEqual((self.cold(A), self.remote()), (self.FULL, []))

    def test_undelivered_release_becomes_a_failure(self):
        self.make(A, 1, verified=False); self.assertIn("waiting", self.go()); self.now = T + 5 * HOUR
        with self.assertRaisesRegex(ValueError, "still not delivered"): self.go()
        self.verify("pre-migrate-20261227-000001.000000000", "failed")
        with self.assertRaisesRegex(ValueError, "did not pass"): self.go()
        self.assertEqual(self.cold(A), self.FULL)

    def test_daily_window_cleans_but_does_not_deliver(self):
        self.make(A, 1); self.go(); self.make(B, 2); self.settle(2); self.assertIn("daily backup window", self.go(may_deliver=False))
        self.assertEqual((self.cold(A), self.cold(B), self.remote()), (self.NONE, self.FULL, [A]))

    def test_unclear_snapshot_or_unfinished_release_stays(self):
        a, _ = self.make(A, 1); self.settle(1); plan = self.backup / ".pre-migration-plan-x.json"; raw = plan.read_text(); plan.unlink()
        with self.assertRaisesRegex(ValueError, "not clear"): self.go()
        self.assertEqual(self.cold(A), self.FULL); plan.write_text(raw); (a / "switched.json").unlink(); self.assertIn("nothing", self.go()); self.assertEqual(self.cold(A), self.FULL)

    def test_catch_up_set_is_delivered_the_same_day(self):
        at = lambda h: datetime(2026, 12, 28, h, 35, tzinfo=timezone.utc); go = lambda h: bool(bundle.leftover_set(self.backup, "05:40", at(h)))
        self.assertFalse(go(9)); f = self.backup / "backup-set-20261228-035944.045881019.json"; f.touch(); self.assertFalse(go(9))
        f.rename(self.backup / "backup-set-20261228-071254.067611650.json"); self.assertEqual((go(7), go(9), go(23)), (False, True, True))
        self.assertFalse(bundle.leftover_set(self.backup, "05:40", datetime(2026, 12, 29, 9, tzinfo=timezone.utc)))

    def test_receiver_keeps_three_and_gives_a_backup_back(self):
        a, pa = self.make(A, 1); want = {"data__token-meter.db": (a / "cold-backup/data/token-meter.db").read_bytes(), "snapshot__monitor.db": (self.backup / pa / "monitor.db").read_bytes()}
        self.go(); far = self.tmp / "far"; far.mkdir()
        for k, v in self.s3.objects.items(): (far / k.rsplit("/", 1)[1]).write_bytes(v)
        bundle.unpack(far, self.tmp / "o1"); bundle.fetch(self.ssh, A, self.tmp / "o2", lambda n: None)
        for f, raw in want.items(): self.assertEqual([(self.tmp / o / f).read_bytes() for o in ("o1", "o2")], [raw, raw])
        for name in ("../sets", "nope"):
            with self.assertRaises((*bundle.ERRORS,)): bundle.fetch(self.ssh, name, self.tmp / "o3", lambda n: None)
        z = self.tmp / "remote/release" / A / "data__token-meter.db.zst"; z.write_bytes(z.read_bytes()[:-9])
        with self.assertRaises(ValueError): bundle.fetch(self.ssh, A, self.tmp / "o4", lambda n: None)
        shutil.rmtree(z.parent)
        for n, name in enumerate(("r1", "r2", "r3", "r4"), 3): self.make(name, n); self.go()
        self.assertEqual(self.remote(), ["r2", "r3", "r4"])


if __name__ == "__main__":
    unittest.main()
