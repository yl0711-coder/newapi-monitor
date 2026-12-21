import hashlib
import json
from pathlib import Path
import shutil
import tempfile
import unittest

import monitor_offsite_runtime_set as runtime


@unittest.skipUnless(shutil.which("zstd"), "zstd required for runtime bundle round trip")
class RuntimeSetTest(unittest.TestCase):
    set_id = "20261217-054336.396692533"

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def make_set(self, version=2):
        d = self.root / "sealed"
        d.mkdir()
        m = {"version": version, "set_id": self.set_id, "migration_plan": "fixture"}
        for role, (prefix, _) in runtime.MEMBERS.items():
            if role == "token_meter" and version == 1:
                continue
            data = role.encode() * 2027
            name = f"{prefix}-{self.set_id}.db"
            (d / name).write_bytes(data)
            m[role] = {"file": name, "bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()}
        p = d / f"backup-set-{self.set_id}.json"
        p.write_text(json.dumps(m))
        return p, m

    def stage_and_unpack(self, version):
        p, manifest = self.make_set(version)
        packed, restored = self.root / "packed", self.root / "restored"
        stage = runtime.run("stage", p, packed)
        expected = ["monitor-main.db.zst", "monitor-facts.db.zst"]
        if version == 2:
            expected.append("monitor-token-meter.db.zst")
        self.assertEqual(stage["files"], expected + ["backup-set.json"])
        self.assertEqual(set(x.name for x in packed.iterdir()), set(stage["files"]))
        self.assertEqual((packed / "backup-set.json").read_bytes(), p.read_bytes())
        extract = runtime.run("unpack", packed, restored)
        self.assertEqual(extract["manifest_sha256"], stage["manifest_sha256"])
        for role in runtime.MEMBERS.keys() & manifest.keys():
            name = manifest[role]["file"]
            self.assertEqual((restored / name).read_bytes(), (p.parent / name).read_bytes())
        self.assertEqual((restored / p.name).read_bytes(), p.read_bytes())

    def test_v1_legacy(self):
        self.stage_and_unpack(1)

    def test_v2_keeps_all_three_members(self):
        self.stage_and_unpack(2)

    def test_v2_missing_or_tampered_member_does_not_publish(self):
        p, manifest = self.make_set()
        meter = p.parent / manifest["token_meter"]["file"]
        original = meter.read_bytes()
        meter.unlink()
        dest = self.root / "packed"
        with self.assertRaisesRegex(ValueError, "token_meter:"):
            runtime.run("stage", p, dest)
        self.assertFalse(dest.exists())
        meter.write_bytes(b"x" * len(original))
        with self.assertRaisesRegex(ValueError, "SHA-256"):
            runtime.run("stage", p, dest)
        self.assertFalse(dest.exists())
        meter.write_bytes(original)
        runtime.run("stage", p, dest)
        (dest / "monitor-token-meter.db.zst").unlink()
        with self.assertRaisesRegex(ValueError, "token_meter:"):
            runtime.run("unpack", dest, self.root / "restored")
        self.assertFalse((self.root / "restored").exists())

    def test_compressed_corruption_is_rejected(self):
        p, _ = self.make_set()
        dest = self.root / "packed"
        runtime.run("stage", p, dest)
        member = dest / "monitor-token-meter.db.zst"
        member.write_bytes(member.read_bytes()[:7])
        with self.assertRaisesRegex(ValueError, "token_meter:"):
            runtime.run("unpack", dest, self.root / "restored")
        self.assertFalse((self.root / "restored").exists())

    def test_mixed_version_path_and_preexisting_output_are_rejected(self):
        p, m = self.make_set()
        m["token_meter"]["file"] = "../outside.db"
        p.write_text(json.dumps(m))
        dest = self.root / "packed"
        with self.assertRaisesRegex(ValueError, "different set"):
            runtime.run("stage", p, dest)
        self.assertFalse(dest.exists())
        m["version"] = 1
        p.write_text(json.dumps(m))
        with self.assertRaisesRegex(ValueError, "V1"):
            runtime.run("stage", p, dest)
        m["version"] = 2
        del m["token_meter"]
        p.write_text(json.dumps(m))
        with self.assertRaisesRegex(ValueError, "required runtime member"):
            runtime.run("stage", p, dest)

    def test_symlink_rejected_and_preexisting_output_left_intact(self):
        p, m = self.make_set()
        dest = self.root / "packed"
        dest.mkdir()
        sentinel = dest / "other-task"
        sentinel.write_bytes(b"leave alone")
        with self.assertRaises(FileExistsError):
            runtime.run("stage", p, dest)
        self.assertEqual(sentinel.read_bytes(), b"leave alone")
        meter = p.parent / m["token_meter"]["file"]
        outside = self.root / "would-have-matched"
        meter.replace(outside)
        meter.symlink_to(outside)
        with self.assertRaisesRegex(ValueError, "token_meter:"):
            runtime.run("stage", p, self.root / "new")
        self.assertFalse((self.root / "new").exists())
