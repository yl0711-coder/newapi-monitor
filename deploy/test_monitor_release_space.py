"""A release starts only with room for its backups on both hosts."""
import json, sys, tempfile, unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import monitor_release_space as space

GB = 10 ** 9
ROOM = {"room": 8 * GB, "need": 4 * GB}


class Space(unittest.TestCase):
    def setUp(self):
        t = tempfile.TemporaryDirectory(); self.addCleanup(t.cleanup); self.root = Path(t.name).resolve()

    def release(self, name, at, delivered):
        d = self.root / name; cold = d / "cold-backup"; (cold / "data").mkdir(parents=True)
        (cold / "data/token-meter.db").write_bytes(b"x")
        (cold / "manifest.json").write_text(json.dumps({"data/token-meter.db": {"bytes": 1, "sha256": "0"}}))
        (d / "switched.json").write_text(json.dumps({"at": at, "pin": "pre-migrate-20270102-000000.000000000"}))
        if delivered: (d / "offloaded.json").write_text("{}")

    def go(self, used=34, free=44, receiver=ROOM, **kw): return space.problems(self.root, 10 * GB, (used * GB, free * GB), receiver, **kw)

    def test_room_on_both_hosts(self):
        self.release("a", 1, True); self.assertEqual(self.go(), [])
        self.assertEqual(self.go(used=34.6, free=43.4), []); [text] = self.go(used=35, free=43); self.assertIn("71%", text)
        [text] = self.go(receiver={"room": 3 * GB, "need": 4 * GB}); self.assertIn("short-term host", text)

    def test_previous_release_must_be_delivered(self):
        self.release("a", 1, True); self.release("b", 2, False); [text] = self.go(); self.assertTrue(text.endswith(": b"))
        self.assertEqual(self.go(urgent=True), []); self.assertEqual(len(self.go(used=50, free=28, urgent=True)), 1)

    def test_live_size_counts_every_store(self):
        (self.root / "x").mkdir(); (self.root / "x/a.db").write_bytes(b"1" * 10); (self.root / "b.db-wal").write_bytes(b"1" * 5)
        self.assertEqual(space.live_bytes(self.root), 15)

    def test_images_in_use_and_the_previous_version_stay(self):
        rows = [("i4", "d4", "4"), ("i3", "d3", "3"), ("i2", "d2", "2"), ("i1", "d1", "1")]; ids = lambda *a: [r[0] for r in space.old_images(rows, *a)]
        self.assertEqual(ids(["i4"], "d2"), ["i3", "i1"])
        self.assertEqual(ids(["i1"], None), ["i2"]); self.assertEqual(ids(["i4"], "gone"), ["i2", "i1"])


if __name__ == "__main__":
    unittest.main()
