from pathlib import Path
import hashlib
import json
import tempfile
import unittest

import monitor_offsite_publish as publisher
from monitor_offsite_runtime_set import MEMBERS


class SimulatedS3:
    def __init__(self):
        self.objects = {}
        self.puts = []
        self.reject = ""
        self.hide = ""
        self.wrong_size = ""
        self.mutate_after_upload = ""
        self.truncated = False

    def __call__(self, *args):
        if args[:2] == ("s3api", "list-objects-v2"):
            prefix = args[args.index("--prefix") + 1]
            data = [{"Key": key, "Size": len(value) + (1 if key.endswith(self.wrong_size) and self.wrong_size else 0)}
                    for key, value in sorted(self.objects.items())
                    if key.startswith(prefix) and not (self.hide and key.endswith(self.hide))]
            return json.dumps({"Contents": data, **({"NextToken": "simulated"} if self.truncated else {})})
        if args[:2] != ("s3", "cp") or args[-2:] != ("--checksum-algorithm", "SHA256"):
            raise AssertionError(args)
        key = args[3][5:].split("/", 1)[1]
        name = key.rsplit("/", 1)[-1]
        if name == self.reject:
            raise OSError("simulated upload failure")
        self.objects[key] = Path(args[2]).read_bytes()
        if name == self.mutate_after_upload:
            Path(args[2]).write_bytes(b"!" * len(self.objects[key]))
        self.puts.append(name)
        return ""


class OffsitePublishTest(unittest.TestCase):
    set_id = "20261217-054336.396692533"

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.runtime = self.root / "staged"
        self.runtime.mkdir()
        self.business = self.root / "business"
        self.business.mkdir()
        self.prefix = f"s3://isolated-test-bucket/daily/2026-12-17/backup-set-{self.set_id}-test_nonce/"
        self.aws = SimulatedS3()

    def make(self, version):
        m = {"version": version, "set_id": self.set_id}
        for role, (src, dst) in MEMBERS.items():
            if role == "token_meter" and version == 1:
                continue
            content = dst.encode()
            (self.runtime / dst).write_bytes(content)
            m[role] = {"file": f"{src}-{self.set_id}.db", "bytes": len(content),
                       "sha256": hashlib.sha256(content).hexdigest()}
        (self.runtime / "backup-set.json").write_text(json.dumps(m))
        for name in publisher.BUSINESS:
            (self.business / name).write_bytes(name.encode())

    def publish(self):
        return publisher.publish(self.runtime, self.business, self.prefix, self.aws)

    def test_complete_marker_is_last_and_covers_all_objects(self):
        self.make(2)
        self.assertEqual(6, self.publish())
        self.assertEqual("MANIFEST.sha256", self.aws.puts[-1])
        self.assertEqual(7, len(self.aws.objects))
        prefix = self.prefix[5:].split("/", 1)[1]
        marker = self.aws.objects[prefix + "MANIFEST.sha256"].decode("ascii")
        for uploaded in self.aws.puts[:-1]:
            digest = hashlib.sha256(self.aws.objects[prefix + uploaded]).hexdigest()
            self.assertIn(f"{digest}  {uploaded}\n", marker)
        self.assertIn("monitor-token-meter.db.zst", marker)

    def test_legacy_and_preexisting_prefix(self):
        self.make(1)
        self.assertEqual(5, self.publish())
        with self.assertRaisesRegex(ValueError, "already in use"):
            self.publish()
        self.assertNotIn("monitor-token-meter.db.zst", self.aws.puts)
        self.assertEqual(6, len(self.aws.puts))

    def test_missing_size_mismatch_and_upload_failure_never_publish_marker(self):
        self.make(2)
        meter = self.runtime / "monitor-token-meter.db.zst"
        value = meter.read_bytes()
        meter.unlink()
        with self.assertRaises(FileNotFoundError):
            self.publish()
        self.assertFalse(self.aws.puts)
        meter.write_bytes(value)
        for behavior in ("hide", "wrong_size", "reject", "truncated", "mutate_after_upload"):
            with self.subTest(behavior=behavior):
                self.aws = SimulatedS3()
                setattr(self.aws, behavior, True if behavior == "truncated" else meter.name)
                with self.assertRaises((OSError, ValueError)):
                    self.publish()
                self.assertNotIn(publisher.MARKER, self.aws.puts)
