import hashlib
import json
import os
from pathlib import Path
import sqlite3
import sys
import tempfile
import types
import unittest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import monitor_release_fastpath as fp  # noqa: E402
import monitor_release_window as w  # noqa: E402


def make_store(path, rows=50):
    db = sqlite3.connect(path, isolation_level=None)
    try:
        db.execute('PRAGMA journal_mode=WAL')
        db.execute('CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)')
        db.execute('BEGIN')
        db.executemany('INSERT INTO t(v) VALUES (?)', [('x' * 100,)] * rows)
        db.execute('COMMIT')
        db.execute('PRAGMA wal_checkpoint(TRUNCATE)')
    finally:
        db.close()


class FakeControl(types.SimpleNamespace):
    def require(self, cond, msg):
        if not cond:
            raise RuntimeError(msg)

    def emit(self, event, **fields):
        self.events.append((event, fields))

    def write_new(self, path, content):
        with open(path, 'x') as f:
            f.write(content)
            f.flush()
            os.fsync(f.fileno())


class FastpathTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        root = Path(self.tmp.name).resolve()
        self.mounts = {'/data': root / 'data', '/evidence': root / 'evidence',
                       '/monthly': root / 'monthly', '/backup': root / 'backup'}
        for p in self.mounts.values():
            p.mkdir()
        (self.mounts['/monthly'] / 'capture').mkdir()
        for path in [self.mounts['/data'] / 'nexus_monitor.db', self.mounts['/data'] / 'usage-facts.db',
                     self.mounts['/evidence'] / 'nginx-evidence.db', self.mounts['/monthly'] / 'receiver.sqlite',
                     self.mounts['/monthly'] / 'funding.sqlite', self.mounts['/monthly'] / 'capture/capture.sqlite']:
            make_store(path)
        stage = root / 'stage'
        stage.mkdir()
        self.c = FakeControl(STAGE=stage, events=[], PROTECTED={
            '/data': ('nexus_monitor.db', 'usage-facts.db'),
            '/evidence': ('nginx-evidence.db',),
            '/monthly': ('receiver.sqlite', 'funding.sqlite', 'capture/capture.sqlite')})

    def tearDown(self):
        self.tmp.cleanup()

    def test_preflight_records_inodes_and_blocks_stop_on_failure(self):
        entries = fp.preflight_integrity(self.c, self.mounts)
        self.assertEqual({e['role'] for e in entries}, {'main', 'facts'})
        main = self.mounts['/data'] / 'nexus_monitor.db'
        self.assertEqual(next(e for e in entries if e['role'] == 'main')['inode'], os.stat(main).st_ino)
        c2 = FakeControl(STAGE=Path(self.tmp.name).resolve() / 'stage2', events=[], PROTECTED=self.c.PROTECTED)
        c2.STAGE.mkdir()
        with self.assertRaises(RuntimeError):
            fp.preflight_integrity(c2, self.mounts, checker=lambda p: False)
        self.assertFalse((c2.STAGE / fp.PREFLIGHT).exists())

    def test_marker_drops_store_whose_inode_changed(self):
        fp.preflight_integrity(self.c, self.mounts)
        facts = self.mounts['/data'] / 'usage-facts.db'
        replacement = facts.with_name('replacement.db')
        make_store(replacement)
        os.replace(replacement, facts)
        marker = fp.write_release_marker(self.c, self.mounts)
        self.assertTrue(marker['force_fresh_snapshot'])
        self.assertEqual([e['role'] for e in marker['preflight_integrity']], ['main'])
        on_disk = json.loads((self.mounts['/backup'] / fp.MARKER).read_text())
        self.assertEqual(on_disk, marker)
        self.assertEqual(os.stat(self.mounts['/backup'] / fp.MARKER).st_mode & 0o777, 0o600)
        self.assertTrue(fp.remove_release_marker(self.mounts))
        self.assertFalse(fp.remove_release_marker(self.mounts))

    def test_cold_copy_skips_app_owned_stores_and_hashes_rest(self):
        manifest = fp.cold_copy_files(self.c, self.mounts)
        dest = self.c.STAGE / 'cold-backup'
        self.assertNotIn('data/nexus_monitor.db', manifest)
        self.assertNotIn('data/usage-facts.db', manifest)
        self.assertEqual(json.loads((dest / fp.APP_OWNED).read_text())['stores'],
                         ['data/nexus_monitor.db', 'data/usage-facts.db'])
        src = self.mounts['/evidence'] / 'nginx-evidence.db'
        self.assertEqual(manifest['evidence/nginx-evidence.db']['sha256'],
                         hashlib.sha256(src.read_bytes()).hexdigest())
        self.assertEqual(len(manifest), 4)
        with self.assertRaises(FileExistsError):
            fp.cold_copy_files(self.c, self.mounts)

    def test_verify_cold_copy_detects_corruption_after_window(self):
        fp.cold_copy_files(self.c, self.mounts)
        self.assertTrue(fp.verify_cold_copy(self.c))
        copy = self.c.STAGE / 'cold-backup/evidence/nginx-evidence.db'
        raw = bytearray(copy.read_bytes())
        raw[-1] ^= 0xFF
        copy.write_bytes(bytes(raw))
        (self.c.STAGE / 'cold-backup' / fp.VERIFICATION).unlink()
        self.assertFalse(fp.verify_cold_copy(self.c))
        doc = json.loads((self.c.STAGE / 'cold-backup' / fp.VERIFICATION).read_text())
        self.assertEqual(doc['files']['evidence/nginx-evidence.db'], 'failed')

    def test_app_owned_set_must_contain_both_monitor_stores(self):
        self.c.PROTECTED = {'/data': ('nexus_monitor.db',)}
        with self.assertRaises(ValueError):
            fp.app_owned_paths(self.c, self.mounts)


class WindowWiringTests(unittest.TestCase):
    def control(self, enabled):
        c = types.SimpleNamespace(checked=lambda *a, **k: None, cold_copy_files='original')
        if enabled is not None:
            c.FASTPATH_SINGLE_COPY = enabled
        return c

    def test_fastpath_is_opt_in(self):
        for value in (None, False, 'yes', 1):
            c = self.control(value)
            w.install(c)
            self.assertEqual(c.cold_copy_files, 'original')
        c = self.control(True)
        w.install(c)
        self.assertTrue(callable(c.cold_copy_files))


class WindowBudgetTests(unittest.TestCase):
    def test_fastpath_moves_budget_to_recovery_reserve(self):
        clock = lambda: 0.0  # noqa: E731
        default = w.window_budget(types.SimpleNamespace(), clock)
        fast = w.window_budget(types.SimpleNamespace(FASTPATH_SINGLE_COPY=True), clock)
        self.assertEqual((default.total, default.reserve), (600, 180))
        self.assertEqual((fast.total, fast.reserve), (600, w.FASTPATH_RECOVERY_RESERVE_SECONDS))
        # Candidate cutoff stays well above the measured 58-72s drill outage.
        self.assertGreaterEqual(fast.total - fast.reserve, 3 * 72)


if __name__ == '__main__':
    unittest.main()
