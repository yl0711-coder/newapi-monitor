"""Historical job isolation and recovery; synthetic input, sockets forbidden."""
from dataclasses import asdict
from contextlib import redirect_stderr, redirect_stdout
import io
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import types
import unittest
from unittest.mock import patch

from test_resume import BINDING, ROOT, Source, START, row
import backfill
import collect
import resume

END = START + 3600
NOW = END + 7 * 86400


class BackfillTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="hk-backfill-test-")
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.normal = resume.Files(self.root / "normal", BINDING)
        self.normal.initialize(START, START + 420)
        self.before = (self.normal.parent.read_bytes(), self.normal.journal.read_bytes())
        self.job = backfill.Job(self.root / "jobs", self.normal.root, BINDING, "synthetic-hour")
        self.sent = []
        network = patch.object(socket, "socket", side_effect=AssertionError("network forbidden"))
        network.start()
        self.addCleanup(network.stop)

    def create(self, start=START, end=END):
        return self.job.create(start, end, "synthetic-approval", now=NOW)

    def send(self, rows):
        self.sent.extend(json.loads(collect.encoded_event(item)) for item in rows)

    def run_job(self, source, **kwargs):
        return self.job.run(source.read, self.send, now=lambda: NOW, clock=lambda: 0, **kwargs)

    def unchanged(self):
        self.assertEqual((self.normal.parent.read_bytes(), self.normal.journal.read_bytes()), self.before)

    def test_explicit_old_hour_creates_separate_bound_progress(self):
        status = self.create()
        self.assertFalse(status["transport_complete"])
        self.assertEqual(status["coverage"], "unverified")
        self.assertEqual(status["next_window"], START)
        manifest = json.loads(self.job.manifest.read_bytes())
        self.assertEqual(manifest["source_binding"], BINDING)
        self.assertNotEqual(self.job._state(self.job._load(NOW)).binding, BINDING)
        self.unchanged()

    def test_regular_initialization_still_refuses_more_than_24_hours(self):
        normal = resume.Files(self.root / "another-normal", BINDING)
        with self.assertRaises(resume.StateError):
            normal.initialize(START, NOW)

    def test_invalid_scope_is_rejected_before_manifest_is_created(self):
        for start, end in ((START, START), (START, END + 300), (START + 1, END),
                           (START, END + 1), (0, 300), (True, 300), (NOW, NOW + 300)):
            with self.subTest(start=start, end=end), self.assertRaises(resume.StateError):
                self.create(start, end)
        self.assertFalse(self.job.manifest.exists())
        self.unchanged()

    def test_id_paths_and_shared_state_roots_are_rejected(self):
        for name in ("", "..", "../normal", "a/b", "A", "a" * 49):
            with self.subTest(name=name), self.assertRaises(resume.StateError):
                backfill.Job(self.root / "jobs", self.normal.root, BINDING, name)
        for path in (self.normal.root, self.normal.root / "child", self.root):
            with self.subTest(path=path), self.assertRaises(resume.StateError):
                backfill.Job(path, self.normal.root, BINDING, "job")

    def test_job_and_progress_symlink_cannot_redirect_writes(self):
        jobs = self.root / "jobs"
        jobs.mkdir()
        (jobs / "alias").symlink_to(self.normal.root, target_is_directory=True)
        with self.assertRaises(resume.StateError):
            backfill.Job(jobs, self.normal.root, BINDING, "alias")
        self.job.root.mkdir()
        (self.job.root / "progress").symlink_to(self.normal.root, target_is_directory=True)
        with self.assertRaises(resume.StateError):
            self.create()
        self.unchanged()

    def test_approval_reference_is_required_and_bounded(self):
        for reference in ("", " ", "bad\nreference", "x" * 129):
            with self.subTest(reference=reference), self.assertRaises(resume.StateError):
                self.job.create(START, END, reference, now=NOW)

    def test_status_of_unknown_job_creates_no_directory(self):
        with self.assertRaises(resume.StateError):
            self.job.status(now=NOW)
        self.assertFalse(self.job.root.exists())

    def test_repeated_create_is_idempotent_but_scope_is_immutable(self):
        self.create()
        manifest = self.job.manifest.read_bytes()
        self.job.create(START, END, "synthetic-approval", now=NOW + 60)
        self.assertEqual(self.job.manifest.read_bytes(), manifest)
        for end, approval in ((END - 300, "synthetic-approval"), (END, "changed-approval")):
            with self.assertRaises(resume.StateError):
                self.job.create(START, end, approval, now=NOW)
        self.assertEqual(self.job.manifest.read_bytes(), manifest)

    def test_hour_finishes_in_three_bounded_rounds_and_stops_at_exclusive_end(self):
        self.create()
        source = Source([row(i + 1, START + i * 300 + 1) for i in range(13)])
        for count in (4, 8, 12):
            result = self.run_job(source)
            self.assertEqual(result["windows"], 4)
            self.assertEqual(result["next_window"], START + count * 300)
        self.assertTrue(result["transport_complete"])
        self.assertEqual([item["source_log_id"] for item in self.sent], list(range(1, 13)))
        self.assertTrue(all(call[0] < END and call[1] <= END and call[-1] == 500 for call in source.calls))
        self.assertEqual(self.run_job(source)["pages"], 0)
        self.assertEqual(len(source.calls), 12)
        self.unchanged()

    def test_dense_old_window_resumes_after_12000_not_from_parent(self):
        self.create(START, START + 300)
        source = Source([row(i) for i in range(1, 12002)])
        self.assertTrue(self.run_job(source)["pending"])
        self.assertEqual(len(self.sent), 12000)
        self.job.create(START, START + 300, "synthetic-approval", now=NOW + 60)
        self.assertTrue(self.run_job(source)["transport_complete"])
        self.assertEqual([r["source_log_id"] for r in self.sent], list(range(1, 12002)))
        self.assertEqual(source.calls[-1][3], 12000)
        self.unchanged()

    def test_source_lease_serializes_normal_and_historical_queries(self):
        self.create()
        source = Source([row(1)])
        with self.normal.locked(), self.assertRaises(BlockingIOError):
            self.run_job(source)
        self.assertEqual(source.calls, [])
        other = backfill.Job(self.root / "jobs", self.normal.root, BINDING, "another")
        other.create(START, END, "synthetic-approval", now=NOW)
        with self.job.normal.locked(), self.assertRaises(BlockingIOError):
            other.run(source.read, self.send, now=lambda: NOW, clock=lambda: 0)
        self.assertEqual(source.calls, [])

    def test_job_lock_refuses_same_job_concurrent_round(self):
        self.create()
        other = backfill.Job(self.root / "jobs", self.normal.root, BINDING, self.job.job_id)
        with self.job.storage.locked(), self.assertRaises(BlockingIOError):
            other.run(Source([]).read, self.send, now=lambda: NOW, clock=lambda: 0)

    def test_wrong_source_and_scope_tampering_stop_before_query(self):
        self.create()
        wrong = backfill.Job(self.root / "jobs", self.normal.root, "wrong-source", self.job.job_id)
        source = Source([])
        with self.assertRaises(resume.StateError):
            wrong.run(source.read, self.send, now=lambda: NOW, clock=lambda: 0)
        data = json.loads(self.job.manifest.read_bytes())
        data["to_time"] -= 300
        self.job.manifest.write_text(json.dumps(data))
        with self.assertRaises(resume.StateError):
            self.run_job(source)
        self.assertEqual(source.calls, [])

    def test_duplicate_fields_unknown_version_and_future_manifest_are_rejected(self):
        self.create()
        original = self.job.manifest.read_bytes()
        for change in ({"version": 2}, {"extra": 1}, {"created_at": NOW + 1}):
            data = json.loads(original)
            data.update(change)
            self.job.manifest.write_text(json.dumps(data))
            with self.assertRaises(resume.StateError):
                self.job.status(now=NOW)
        self.job.manifest.write_bytes(original.rstrip()[:-1] + b',"version":1}')
        with self.assertRaises(resume.StateError):
            self.job.status(now=NOW)

    def test_missing_manifest_does_not_bless_or_reset_orphaned_progress(self):
        self.create()
        self.job.manifest.unlink()
        with self.assertRaises(resume.StateError):
            self.create()
        self.assertFalse(self.job.manifest.exists())

    def test_interrupted_create_recovers_manifest_without_replacing_scope(self):
        original = self.job._seed
        with patch.object(self.job, "_seed", side_effect=OSError()):
            with self.assertRaises(OSError):
                self.create()
        manifest = self.job.manifest.read_bytes()
        self.job._seed = original
        self.create()
        self.assertEqual(self.job.manifest.read_bytes(), manifest)
        self.assertEqual(self.job.status(now=NOW)["next_window"], START)

    def test_interrupted_progress_seed_can_retry_only_fresh_journal(self):
        original = resume.Files._atomic
        def fail_parent(state, path, raw):
            if path.name == "next-window":
                raise OSError()
            return original(state, path, raw)
        with patch.object(resume.Files, "_atomic", fail_parent):
            with self.assertRaises(OSError):
                self.create()
        self.create()
        self.assertEqual(self.job.status(now=NOW)["next_window"], START)

    def test_out_of_scope_or_unconfirmed_completed_progress_is_rejected(self):
        self.create()
        state = self.job._state(self.job._load(NOW))
        for cursor in (START - 300, END, END + 300):
            state.parent.write_text(str(cursor) + "\n")
            with self.assertRaises(resume.StateError):
                self.job.status(now=NOW)

    def test_sql_failure_or_partial_ack_retries_without_losing_tail(self):
        self.create(START, START + 300)
        source = Source([row(i) for i in range(1, 602)])
        def fail_after_ack(rows):
            self.send(rows)
            raise TimeoutError()
        with self.assertRaises(TimeoutError):
            self.job.run(source.read, fail_after_ack, now=lambda: NOW, clock=lambda: 0)
        self.assertEqual(self.job.status(now=NOW)["next_window"], START)
        self.run_job(source)
        self.assertEqual(len(self.sent), 1101)
        self.assertEqual({r["source_log_id"] for r in self.sent}, set(range(1, 602)))
        self.unchanged()

    def test_round_report_failure_does_not_reset_committed_progress(self):
        self.create(START, START + 300)
        original = self.job.storage._atomic
        def fail_report(path, raw):
            if path.name == "last-round.json":
                raise OSError()
            return original(path, raw)
        source = Source([row(1)])
        with patch.object(self.job.storage, "_atomic", side_effect=fail_report):
            with self.assertRaises(OSError):
                self.run_job(source)
        self.assertTrue(self.job.status(now=NOW)["transport_complete"])
        self.run_job(source)
        self.assertEqual(len(source.calls), 1)
        self.assertEqual(len(self.sent), 1)

    def test_budget_yield_does_not_run_a_query(self):
        self.create()
        source = Source([row(1)])
        result = self.run_job(source, deadline=12)
        self.assertTrue(result["pending"])
        self.assertEqual(source.calls, [])
        self.assertFalse(result["transport_complete"])

    def test_normal_misses_late_row_and_independent_job_recovers_it(self):
        source = Source([row(1)])
        resume.sync(self.normal, source.read, self.send, now=lambda: START + 420, clock=lambda: 0)
        late = Source([row(1), row(2, START + 50)])
        resume.sync(self.normal, late.read, self.send, now=lambda: NOW, clock=lambda: 0)
        self.assertEqual([r["source_log_id"] for r in self.sent], [1])
        self.before = (self.normal.parent.read_bytes(), self.normal.journal.read_bytes())
        self.create(START, START + 300)
        self.run_job(late)
        self.assertEqual([r["source_log_id"] for r in self.sent], [1, 1, 2])
        self.unchanged()

    def test_cli_create_and_status_never_instantiate_cloud_adapter(self):
        env = {"HK_USAGE_BACKFILL_DIR": str(self.root / "jobs"), "HK_USAGE_STATE_DIR": str(self.normal.root)}
        for action in ("create", "status"):
            argv = ["backfill.py", action, "--job-id", self.job.job_id]
            if action == "create":
                argv += ["--from-time", str(START), "--to-time", str(END), "--approval-ref", "synthetic-approval"]
            with patch.dict(os.environ, env), patch.object(sys, "argv", argv), redirect_stdout(io.StringIO()) as output:
                with patch.object(collect, "configuration", return_value={"binding": BINDING}):
                    with patch.object(collect, "Adapters", side_effect=AssertionError("cloud adapter constructed")):
                        self.assertEqual(backfill.main(), 0)
                self.assertEqual(json.loads(output.getvalue())["coverage"], "unverified")
        self.unchanged()

    def test_cli_failure_redacts_arbitrary_exception_body(self):
        with patch.object(sys, "argv", ["backfill.py", "run", "--job-id", "synthetic-hour"]):
            with patch.object(collect, "configuration", side_effect=RuntimeError("private-synthetic-key")):
                with redirect_stdout(io.StringIO()) as output:
                    self.assertEqual(backfill.main(), 1)
        self.assertNotIn("private-synthetic-key", output.getvalue())

    def test_cli_run_deadline_is_pending_and_adapter_is_closed(self):
        closed = []
        adapter = types.SimpleNamespace(read_page=lambda *_: [], send_page=self.send,
                                        partition=lambda rows: [rows], close=lambda: closed.append(True))
        env = {"HK_USAGE_BACKFILL_DIR": str(self.root / "jobs"), "HK_USAGE_STATE_DIR": str(self.normal.root)}
        with patch.dict(os.environ, env), patch.object(sys, "argv", ["backfill.py", "run", "--job-id", "job"]):
            with patch.object(collect, "configuration", return_value={"binding": BINDING}):
                with patch.object(collect, "Adapters", return_value=adapter):
                    with patch.object(backfill.Job, "run", side_effect=resume.RunDeadline()):
                        with redirect_stdout(io.StringIO()) as output:
                            self.assertEqual(backfill.main(), 0)
        result = json.loads(output.getvalue())
        self.assertEqual(result["reason"], "run_budget_exhausted")
        self.assertEqual(result["coverage"], "unverified")
        self.assertEqual(closed, [True])
        self.unchanged()

    def test_invalid_stop_is_rejected_without_sql_or_state_change(self):
        source = Source([])
        for stop in (True, 0, -300, START + 1, "invalid"):
            with self.subTest(stop=stop), self.assertRaises(resume.StateError):
                resume.sync(self.normal, source.read, self.send, now=lambda: NOW, clock=lambda: 0, stop_at=stop)
        self.assertEqual(source.calls, [])
        self.unchanged()

    def test_actual_process_crash_releases_both_locks_and_resumes(self):
        self.create(START, START + 300)
        script = '''
import os, sys
from pathlib import Path
from test_resume import Source, row, START, BINDING
from test_backfill import NOW
import backfill, resume
job = backfill.Job(Path(sys.argv[1])/"jobs", Path(sys.argv[1])/"normal", BINDING, "synthetic-hour")
original = resume.Files.save_position
def save(state, p):
    original(state, p)
    if p.source_id == 500:
        os._exit(74)
resume.Files.save_position = save
def send(rows):
    with open(Path(sys.argv[1])/"synthetic-acks", "a") as output:
        output.write("".join(str(r["id"])+"\\n" for r in rows))
        output.flush()
        os.fsync(output.fileno())
job.run(Source([row(i) for i in range(1,502)]).read, send, now=lambda:NOW, clock=lambda:0)
'''
        env = {"PYTHONPATH": str(ROOT) + os.pathsep + str(ROOT / "tests"), "PYTHONDONTWRITEBYTECODE": "1"}
        child = subprocess.run([sys.executable, "-B", "-c", script, str(self.root)], env=env,
                               capture_output=True, text=True, timeout=5)
        self.assertEqual(child.returncode, 74, child.stderr)
        self.run_job(Source([row(i) for i in range(1, 502)]))
        first = [int(s) for s in (self.root / "synthetic-acks").read_text().splitlines()]
        self.assertEqual(first + [r["source_log_id"] for r in self.sent], list(range(1, 502)))
        self.unchanged()


if __name__ == "__main__":
    unittest.main()
