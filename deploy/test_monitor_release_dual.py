import json
import os
from pathlib import Path
import sqlite3
import tempfile
import time
import unittest
from unittest.mock import patch

import monitor_release_dual as dual


class DualTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.j, self.old, self.new = [Path(tmp.name).resolve() / d for d in ("j", "old", "new")]
        self.args = self.j, self.old, self.new
        for p in self.args:
            p.mkdir()
        for name in dual.PAIR:
            db = sqlite3.connect(self.old / name)
            db.execute("CREATE TABLE baseline(id integer primary key)")
            db.close()
        self.deadline = time.monotonic() + 30

    def copy(self):
        dual.freeze(*self.args)
        dual.fork_pair(*self.args, self.deadline)
        dual.require_copy(*self.args)

    def rollback(self):
        dual.decide(*self.args, "rollback", 0)
        dual.require_rollback(*self.args)

    def test_no_shared_inode_after_migration(self):
        self.copy()
        for name in dual.PAIR:
            self.assertFalse((self.old / name).samefile(self.new / name))
            db = sqlite3.connect(self.new / name)
            db.execute("DROP TABLE baseline")
            db.close()
        self.rollback()
        for name in dual.PAIR:
            db = sqlite3.connect(self.old / name)
            self.assertEqual(db.execute("SELECT * FROM baseline").fetchall(), [])
            db.close()

    def test_partial_copy_not_bootable(self):
        dual.freeze(*self.args)
        copy = dual._copy_hashed
        def partial(a, b):
            if a.name == dual.PAIR[1]:
                raise OSError("interrupted")
            return copy(a, b)
        with patch.object(dual, "_copy_hashed", partial):
            # Exercise interrupt after one destination was written.
            with self.assertRaisesRegex(OSError, "interrupted"):
                dual.fork_pair(*self.args, self.deadline)
        with self.assertRaises(FileNotFoundError):
            dual.require_copy(*self.args)
        self.rollback()

    def test_readback_mismatch(self):
        dual.freeze(*self.args)
        copy = dual._copy_hashed
        def corrupt(a, b):
            meta = copy(a, b)
            b.write_bytes(b"wrong")
            return meta
        with patch.object(dual, "_copy_hashed", corrupt), self.assertRaisesRegex(ValueError, "verification"):
            dual.fork_pair(*self.args, self.deadline)
        self.rollback()

    def test_old_mutation(self):
        self.copy()
        (self.old / dual.PAIR[0]).touch()
        (self.old / dual.PAIR[0]).write_bytes(b"0" * 4096)
        with self.assertRaises(ValueError):
            self.rollback()

    def test_replaced_target(self):
        self.copy()
        self.new.rename(self.new.with_name("other"))
        self.new.mkdir()
        with self.assertRaises(ValueError):
            dual.require_copy(*self.args)

    def test_crash_after_commit_denies_retry_and_rollback(self):
        self.copy()
        dual.decide(*self.args, "commit", self.deadline, verified=True)
        (self.new / "token-meter.db").touch()
        with self.assertRaises(FileExistsError):
            self.rollback()
        with self.assertRaises(ValueError):
            dual.require_rollback(*self.args)
        with self.assertRaises(ValueError):
            dual.freeze(*self.args)

    def test_interrupted_no_decision(self):
        self.copy()
        with self.assertRaises(FileNotFoundError):
            dual.require_rollback(*self.args)
        with self.assertRaises(ValueError):
            dual.decide(*self.args, "commit", self.deadline)

    def test_reject_hot_or_unknown_files(self):
        for name in ("usage-facts.db-wal", "nexus_monitor.db-journal", "extra.db"):
            p = self.old / name
            p.touch()
            with self.assertRaises(ValueError):
                dual.freeze(*self.args)
            p.unlink()

    def test_hardlink_refused(self):
        os.link(self.old / dual.PAIR[0], self.j.parent / "alias")
        with self.assertRaises(ValueError):
            dual.freeze(*self.args)

    def test_shutdown_proofs_stay_on_old_volume(self):
        for name in dual.PAIR:
            s = (self.old / name).stat()
            path = self.old / (name + ".monitor-clean-shutdown.json")
            proof = {"version":1, "created_at":"now", "validation":"clean_shutdown", "path":"/data/"+name,
                     "main":{"present":True,"size_bytes":s.st_size,"mod_time_ns":s.st_mtime_ns},
                     "wal":{"present":False}}
            path.write_text(json.dumps(proof))
        self.copy()
        self.assertEqual(set(p.name for p in self.new.iterdir()), set(dual.PAIR))
        proof["wal"]["present"] = True
        path.write_text(json.dumps(proof))
        with self.assertRaises(ValueError):
            self.rollback()

    def test_portal_scratch_only_if_empty(self):
        scratch = self.old / ".portal-export-tmp"
        scratch.mkdir()
        self.copy()
        (scratch / "pending").touch()
        with self.assertRaises(ValueError):
            self.rollback()

    def test_refuse_swapped_candidate_file(self):
        self.copy()
        (self.new / dual.PAIR[0]).rename(self.new / "saved")
        (self.new / dual.PAIR[0]).touch()
        with self.assertRaisesRegex(ValueError, "replaced"):
            dual.decide(*self.args, "commit", self.deadline, verified=True)
        self.rollback()

    def test_missing_or_corrupt_decision_blocks_rollback(self):
        self.copy()
        (self.j / "decision").write_text("{")
        with self.assertRaises(ValueError):
            dual.require_rollback(*self.args)
        with self.assertRaises(FileExistsError):
            self.rollback()

    def test_deadline(self):
        self.copy()
        with self.assertRaises(ValueError):
            dual.decide(*self.args, "commit", 0, verified=True)
        self.rollback()

    def test_actual_destination_proofs(self):
        b = self.j.parent / "backup"
        b.mkdir()
        dual.freeze(*self.args)
        dual.fork_pair(*self.args, self.deadline, check_target=True)
        dual.publish_copy_checks(*self.args, b, self.deadline)
        marker = json.loads((b / dual.MARKER).read_text())
        self.assertTrue(marker["force_fresh_snapshot"])
        for entry in marker["preflight_integrity"]:
            n = entry["source_file"]
            self.assertEqual(entry["inode"], (self.new / n).stat().st_ino)
            self.assertNotEqual(entry["inode"], (self.old / n).stat().st_ino)
        with self.assertRaises(ValueError):
            dual.publish_copy_checks(*self.args, b, self.deadline)

    def test_cache_hint_private_source_only_and_failure_is_optional(self):
        seen = []
        def advise(fd, offset, length, advice):
            seen.append((os.fstat(fd).st_ino, offset, length, advice))
            raise OSError("unsupported cache hint")

        dual.freeze(*self.args)
        with patch.object(os, "posix_fadvise", advise, create=True), \
             patch.object(os, "POSIX_FADV_DONTNEED", 4, create=True):
            dual.fork_pair(*self.args, self.deadline, check_target=True)
        self.assertEqual(seen, [((self.old / n).stat().st_ino, 0, 0, 4) for n in dual.PAIR])
        doc = dual._load(self.j, "copied")
        self.assertEqual(set(doc["proofs"]), set(dual.PAIR))
        for name, proof in doc["proofs"].items():
            self.assertEqual(proof["inode"], (self.new / name).stat().st_ino)
            self.assertEqual(proof["quick_check"], "ok")
        self.rollback()

    def test_unchecked_copy_does_not_touch_cache(self):
        with patch.object(dual, "_release_source_cache") as release:
            self.copy()
            release.assert_not_called()

    def freeze_three(self):
        with self.assertRaises(ValueError):
            dual.freeze(*self.args, stores=dual.TRIPLE)
        meter = self.old / "token-meter.db"
        db = sqlite3.connect(meter)
        db.execute("CREATE TABLE ledger(id integer primary key)")
        db.close()
        with self.assertRaises(ValueError):
            dual.freeze(*self.args)
        dual.freeze(*self.args, stores=dual.TRIPLE)
        with self.assertRaises(ValueError):
            dual.fork_pair(*self.args, self.deadline)

    def test_meter_proof_is_separate_from_app_pair_and_rollback_is_fenced(self):
        self.freeze_three()
        dual.fork_pair(*self.args, self.deadline, check_target=True)
        b = self.j.parent / "backup"
        b.mkdir()
        timings = dual.publish_copy_checks(*self.args, b, self.deadline)
        self.assertEqual(set(timings), set(dual.TRIPLE))
        marker = json.loads((b / dual.MARKER).read_text())
        self.assertEqual([e["source_file"] for e in marker["preflight_integrity"]], list(dual.PAIR))
        (self.new / "token-meter.db").unlink()
        with self.assertRaises(ValueError):
            dual.require_copy(*self.args)
        with self.assertRaises(OSError):
            dual.decide(*self.args, "commit", self.deadline, verified=True)
        self.rollback()
        (self.old / "token-meter.db").unlink()
        with self.assertRaises(ValueError):
            dual.require_rollback(*self.args)

    def test_three_store_commit(self):
        self.freeze_three()
        dual.fork_pair(*self.args, self.deadline, check_target=True)
        dual.require_copy(*self.args)
        dual.decide(*self.args, "commit", self.deadline, verified=True)
        with self.assertRaises(ValueError):
            dual.require_rollback(*self.args)

    def test_three_store_bad_meter_or_sidecar_blocks_copy(self):
        self.freeze_three()
        (self.old / "token-meter.db-wal").touch()
        with self.assertRaises(ValueError):
            dual.fork_pair(*self.args, self.deadline, check_target=True)

    def test_no_proof_for_unchecked_copy(self):
        self.copy()
        b = self.j.parent / "backup"
        b.mkdir()
        with self.assertRaises(ValueError):
            dual.publish_copy_checks(*self.args, b, self.deadline)

    def test_stale_check_or_changed_copy(self):
        b = self.j.parent / "backup"
        b.mkdir()
        dual.freeze(*self.args)
        dual.fork_pair(*self.args, self.deadline, check_target=True)
        with patch.object(dual.time, "time", return_value=time.time()+1201), self.assertRaises(ValueError):
            dual.publish_copy_checks(*self.args, b, self.deadline)
        (self.new / dual.PAIR[0]).write_bytes(b"x"*4096)
        with self.assertRaises(ValueError):
            dual.publish_copy_checks(*self.args, b, self.deadline)
        self.assertFalse(any(b.iterdir()))

    def test_bad_database_even_if_copy_matches(self):
        (self.old / dual.PAIR[0]).write_bytes(b"x"*4096)
        dual.freeze(*self.args)
        with self.assertRaises(sqlite3.DatabaseError):
            dual.fork_pair(*self.args, self.deadline, check_target=True)
        self.assertFalse((self.j/"copied").exists())
        self.rollback()

    def test_budget(self):
        self.assertEqual(dual.decision_limit(150, 90), 390)
        self.assertEqual(dual.decision_limit(25, 200), 340)
        for args in [(10, 540), (0, 50), (1, 1, 10), (2, float("nan"))]:
            with self.assertRaises(ValueError):
                dual.decision_limit(*args)

    def test_rehearsal_reserves_worst_complete_path_and_safety_minute(self):
        self.assertEqual(dual.rehearsal_cutoff([46769, 46499], [47000]), 480)
        self.assertEqual(dual.rehearsal_cutoff([48001, 11000], [10000]), 475)
        self.assertEqual(dual.rehearsal_cutoff([30000], [80100, 12000]), 435)
        self.assertEqual(dual.rehearsal_cutoff([72000], [64000]), 450)

    def test_rehearsal_does_not_guess_missing_or_unaffordable_timings(self):
        for bad in ([], [0], [True], [1.5], [10000, -1], [float("nan")], [432000]):
            for args in ((bad, [41000]), ([41000], bad)):
                with self.subTest(args=args), self.assertRaises(ValueError):
                    dual.rehearsal_cutoff(*args)


if __name__ == "__main__":
    unittest.main()
