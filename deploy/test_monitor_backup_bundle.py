"""Release backups leave the host only as two verified copies."""
import hashlib, json, os, shutil, sys, tempfile, unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import monitor_backup_bundle as bundle

T = 1_800_000_000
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
        self.ssh, self.s3, self.healthy, self.now = [str(ssh)], S3(), True, T + 90000

    def write(self, path, raw):
        path.parent.mkdir(parents=True, exist_ok=True); path.write_bytes(raw)
        return {"bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}

    def make(self, name, n, verified=True):
        d, pin = self.root / name, f"pre-migrate-20261227-00000{n}.000000000"
        m = {f: self.write(d / "cold-backup" / f, os.urandom(300000)) for f in ("data/token-meter.db", "evidence/nginx-evidence.db", "monthly/capture/capture.sqlite")}
        (d / "cold-backup/manifest.json").write_text(json.dumps(m)); (d / "switched.json").write_text(json.dumps({"at": T + n * 10000, "pin": pin}))
        s = [dict(role=r, snapshot_file=f, size_bytes=x["bytes"], file_sha256=x["sha256"]) for r, f in (("main", "monitor.db"), ("facts", "usage-facts.db")) for x in [self.write(self.backup / pin / f, os.urandom(300000))]]
        raw = json.dumps({"stores": s}).encode(); self.write(self.backup / pin / "manifest.json", raw)
        (self.backup / pin / "READY").write_text("sha256:" + hashlib.sha256(raw).hexdigest())
        if verified: self.verify(pin)
        for p in self.backup.glob(".pre-migration-plan-*"): p.unlink()
        (self.backup / ".pre-migration-plan-x.json").write_text(json.dumps({"snapshot_dir": pin}))
        return d, pin

    def verify(self, pin, status="passed"): (self.backup / f".pre-migrate-verification-{pin}.json").write_text(json.dumps({"snapshot_dir": pin, "status": status}))
    def go(self, is_open=lambda p: False):
        return bundle.offload(self.root, self.backup, self.tmp / "state", lambda p: bundle.Bucket(self.s3, "b", "0" * 12, p),
                              lambda: self.healthy, lambda: None, ssh=self.ssh, is_open=is_open, now=lambda: self.now)
    def cold(self, name): return sorted(p.name for p in (self.root / name / "cold-backup").rglob("*") if p.is_file())
    def remote(self): return sorted(p.name for p in (self.tmp / "remote/release").glob("*"))
    FULL = ["capture.sqlite", "manifest.json", "nginx-evidence.db", "token-meter.db"]

    def test_older_release_leaves_only_after_both_copies_and_restores(self):
        a, pa = self.make(A, 1); b, pb = self.make(B, 2)
        want = {"data__token-meter.db": (a / "cold-backup/data/token-meter.db").read_bytes(), "snapshot__monitor.db": (self.backup / pa / "monitor.db").read_bytes()}
        self.assertIn(A, self.go())
        self.assertEqual((self.cold(A), self.cold(B)), (["manifest.json"], self.FULL))
        self.assertFalse((self.backup / pa).exists()); self.assertTrue((self.backup / pb / "monitor.db").exists())
        self.assertEqual(self.remote(), [A, B]); self.assertEqual(list((self.tmp / "state").iterdir()), [])
        far = self.tmp / "far"; far.mkdir()
        for k, v in self.s3.objects.items():
            if f"/{A}/" in k: (far / k.rsplit("/", 1)[1]).write_bytes(v)
        for i, src in enumerate((self.tmp / "remote/release" / A, far)):
            out = self.tmp / f"out{i}"; bundle.unpack(src, out)
            for f, raw in want.items(): self.assertEqual((out / f).read_bytes(), raw)
        n = len(self.s3.objects); self.assertIn("none", self.go()); self.assertEqual(len(self.s3.objects), n)
        self.make(C, 3); self.assertIn(B, self.go()); self.assertEqual(self.remote(), [B, C]); self.assertEqual(self.cold(C), self.FULL)

    def test_any_failure_keeps_everything(self):
        self.make(A, 1); _, pb = self.make(B, 2); ok = self.ssh
        def kept(): self.assertEqual((self.cold(A), self.cold(B)), (self.FULL, self.FULL)); self.assertEqual(len(list(self.backup.glob("pre-migrate-*"))), 2); self.assertEqual(list((self.tmp / "state").iterdir()), [])
        for change in ("s3", "checksum", "ssh"):
            self.s3.fail, self.s3.lie, self.ssh = change == "s3", change == "checksum", ["/bin/false"] if change == "ssh" else ok
            with self.assertRaises(bundle.ERRORS): self.go()
            kept()
        self.s3 = S3(); self.ssh = ok
        with self.assertRaisesRegex(ValueError, "in use"): self.go(is_open=lambda p: True)
        kept(); self.assertIn(A, self.go())

    def test_damaged_local_file_is_never_accepted_or_removed(self):
        a, _ = self.make(A, 1); self.make(B, 2); p = a / "cold-backup/data/token-meter.db"; raw = bytearray(p.read_bytes()); raw[1000] ^= 1; p.write_bytes(raw)
        with self.assertRaisesRegex(ValueError, "does not match"): self.go()
        self.assertEqual((self.cold(A), self.remote()), (self.FULL, []))

    def test_release_cleaned_by_hand_is_skipped(self):
        a, pa = self.make(A, 1); self.make(B, 2); shutil.rmtree(self.backup / pa); (a / "cold-backup/data/token-meter.db").unlink()
        with self.assertRaises(bundle.ERRORS): self.go()
        (a / "retired.json").write_text("{}"); self.assertIn("none", self.go()); self.assertEqual(self.remote(), [B])

    def test_waits_for_a_settled_release(self):
        self.make(A, 1); _, pb = self.make(B, 2, verified=False); self.assertIn("waiting", self.go())
        self.verify(pb, "failed")
        with self.assertRaisesRegex(ValueError, "did not pass"): self.go()
        self.assertEqual(self.cold(A), self.FULL); self.verify(pb)
        self.healthy = False; self.assertIn("waiting", self.go()); self.healthy = True
        self.now = T + 2 * 10000 + 60; self.assertIn("waiting", self.go()); self.assertEqual(self.cold(A), self.FULL)

    def test_current_rollback_point_and_unfinished_release_stay(self):
        _, pa = self.make(A, 1); self.make(B, 2); (self.backup / ".pre-migration-plan-x.json").write_text(json.dumps({"snapshot_dir": pa}))
        with self.assertRaisesRegex(ValueError, "rollback point"): self.go()
        self.assertEqual(self.cold(A), self.FULL)
        (self.root / A / "switched.json").unlink(); self.go(); self.assertEqual(self.cold(A), self.FULL)


if __name__ == "__main__":
    unittest.main()
