"""Offline, synthetic collector regressions. No installed cloud SDK is needed."""
import ast
from bisect import bisect_right
from dataclasses import asdict, replace
from contextlib import redirect_stdout
from contextlib import redirect_stderr
import io
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile
import types
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import collect
import resume

START = 1797728400
NOW = START + 420
BINDING = "synthetic-source-v1"


def row(log_id, at=START + 1, **changes):
    out = dict(id=log_id, created_at=at, type=2, user_id=1, token_id=2, channel_id=3,
               channel_name="synthetic", group="test", model_name="test-model",
               request_id="test-" + str(log_id), quota=7, prompt_tokens=11,
               completion_tokens=13, cache_read=None, cache_write=None, cache_creation=None)
    out.update(changes)
    return out


class Source:
    def __init__(self, rows):
        self.rows = rows
        self.keys = [(r["created_at"], r["id"]) for r in rows]
        self.calls = []

    def read(self, start, end, at, log_id, size):
        self.calls.append((start, end, at, log_id, size))
        index = bisect_right(self.keys, (at, log_id))
        return [r for r in self.rows[index:index + size] if start <= r["created_at"] < end]


class CollectorTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="hk-resume-test-")
        self.addCleanup(self.tmp.cleanup)
        self.network = patch.object(socket, "socket", side_effect=AssertionError("network forbidden"))
        self.network.start()
        self.addCleanup(self.network.stop)
        self.state = resume.Files(Path(self.tmp.name) / "state", BINDING)
        self.state.initialize(START, NOW)
        self.sent = []

    def run_sync(self, source, send=None, **kwargs):
        return resume.sync(self.state, source.read, send or self.send,
                           now=lambda: NOW, clock=lambda: 0, **kwargs)

    def send(self, rows):
        # Exercise the production event validation, not just a counting fake.
        for item in rows:
            collect.encoded_event(item)
            self.sent.append(item["id"])

    def test_11999_same_second_finishes_within_one_round(self):
        source = Source([row(i) for i in range(1, 12000)])
        result = self.run_sync(source)
        self.assertEqual((result["windows"], result["pages"], result["pending"]), (1, 24, False))
        self.assertEqual(self.sent, list(range(1, 12000)))
        self.assertEqual(self.state.next_window(), START + 300)

    def test_12000_full_pages_need_bounded_eof_confirmation(self):
        source = Source([row(i) for i in range(1, 12001)])
        first = self.run_sync(source)
        self.assertEqual((first["pages"], first["pending"]), (24, True))
        self.assertEqual(self.state.next_window(), START)
        self.assertEqual(self.state.position(START).source_id, 12000)
        second = self.run_sync(source)
        self.assertEqual((second["pages"], second["windows"]), (1, 1))
        self.assertEqual(len(self.sent), 12000)
        self.assertEqual(source.calls[-1][2:4], (START + 1, 12000))
        self.assertEqual(self.state.next_window(), START + 300)

    def test_12001_continues_without_resending_first_12000(self):
        source = Source([row(i) for i in range(1, 12002)])
        self.assertTrue(self.run_sync(source)["pending"])
        self.assertEqual(self.state.next_window(), START)
        result = self.run_sync(source)
        self.assertEqual((result["rows"], result["windows"]), (1, 1))
        self.assertEqual(self.sent, list(range(1, 12002)))
        self.assertEqual(len(source.calls), 25)
        self.assertTrue(all(call[-1] == 500 and call[1] - call[0] == 300 for call in source.calls))

    def test_multiple_dense_rounds_make_monotonic_progress(self):
        source = Source([row(i) for i in range(1, 24003)])
        for expected in (12000, 24000):
            self.assertTrue(self.run_sync(source)["pending"])
            self.assertEqual(self.state.position(START).source_id, expected)
        self.assertFalse(self.run_sync(source)["pending"])
        self.assertEqual(self.sent, list(range(1, 24003)))

    def test_four_window_cap_and_two_minute_lag(self):
        source = Source([])
        result = resume.sync(self.state, source.read, self.send, now=lambda: START + 1920, clock=lambda: 0)
        self.assertEqual((result["windows"], result["pages"], result["pending"]), (4, 4, True))
        self.assertEqual(self.state.next_window(), START + 1200)
        result = resume.sync(self.state, source.read, self.send, now=lambda: START + 1320, clock=lambda: 0)
        self.assertEqual(result["pages"], 0)
        self.assertEqual(len(source.calls), 4)

    def test_query_failure_keeps_acknowledged_position(self):
        source = Source([row(i) for i in range(1, 602)])
        original = source.read
        def fail_second(*args):
            if source.calls:
                raise TimeoutError("synthetic sql timeout")
            return original(*args)
        source.read = fail_second
        with self.assertRaises(TimeoutError):
            self.run_sync(source)
        self.assertEqual(self.state.position(START).source_id, 500)
        source.read = original
        self.run_sync(source)
        self.assertEqual(self.sent, list(range(1, 602)))

    def test_send_failure_before_ack_does_not_advance(self):
        source = Source([row(1)])
        with self.assertRaises(TimeoutError):
            self.run_sync(source, send=lambda _: (_ for _ in ()).throw(TimeoutError()))
        self.assertEqual(self.state.position(START), resume.Position.fresh(BINDING, START))
        self.assertEqual(self.state.next_window(), START)
        self.run_sync(source)
        self.assertEqual(self.sent, [1])

    def test_lost_ack_replays_same_ids_without_missing_tail(self):
        source = Source([row(i) for i in range(1, 602)])
        def lose_ack(rows):
            self.send(rows)
            raise TimeoutError()
        with self.assertRaises(TimeoutError):
            self.run_sync(source, send=lose_ack)
        self.assertEqual(self.state.position(START).source_id, 0)
        self.run_sync(source)
        self.assertEqual(len(self.sent), 1101)
        self.assertEqual(set(self.sent), set(range(1, 602)))

    def test_page_fsync_failure_replays_only_uncommitted_page(self):
        source = Source([row(i) for i in range(1, 602)])
        with patch.object(resume.os, "fsync", side_effect=OSError("synthetic fsync failure")):
            with self.assertRaises(OSError):
                self.run_sync(source)
        self.assertEqual(self.state.position(START).source_id, 0)
        self.assertEqual(list(self.state.root.glob("*.tmp")), [])
        self.run_sync(source)
        self.assertEqual(set(self.sent), set(range(1, 602)))

    def test_directory_fsync_failure_after_page_rename_is_recoverable(self):
        source = Source([row(i) for i in range(1, 602)])
        with patch.object(self.state, "_sync_directory", side_effect=OSError()):
            with self.assertRaises(OSError):
                self.run_sync(source)
        self.assertEqual(self.state.position(START).source_id, 500)
        self.assertEqual(self.state.next_window(), START)
        self.run_sync(source)
        self.assertEqual(self.sent, list(range(1, 602)))

    def test_parent_failure_recovers_from_durable_complete_journal(self):
        source = Source([row(1)])
        original = self.state._atomic
        def fail_parent(path, raw):
            if path == self.state.parent:
                raise OSError("synthetic parent failure")
            original(path, raw)
        with patch.object(self.state, "_atomic", side_effect=fail_parent):
            with self.assertRaises(OSError):
                self.run_sync(source)
        self.assertTrue(self.state.position(START).complete)
        self.assertEqual(self.state.next_window(), START)
        self.run_sync(source)
        self.assertEqual(len(source.calls), 1)
        self.assertEqual(self.sent, [1])
        self.assertEqual(self.state.next_window(), START + 300)

    def test_parent_directory_fsync_failure_accepts_visible_old_or_new_state(self):
        source = Source([row(1)])
        original = self.state._sync_directory
        calls = []
        def fail_parent_sync():
            calls.append(1)
            if len(calls) == 2:
                raise OSError()
            original()
        with patch.object(self.state, "_sync_directory", side_effect=fail_parent_sync):
            with self.assertRaises(OSError):
                self.run_sync(source)
        self.assertEqual(self.state.next_window(), START + 300)
        self.run_sync(source)
        self.assertEqual(self.sent, [1])

    def test_cooperative_budget_yields_without_sql(self):
        source = Source([row(1)])
        result = self.run_sync(source, deadline=12)
        self.assertTrue(result["pending"])
        self.assertEqual(source.calls, [])
        self.assertEqual(self.state.next_window(), START)

    def test_deadline_during_send_does_not_advance(self):
        def expire(_):
            raise resume.RunDeadline()
        with self.assertRaises(resume.RunDeadline):
            self.run_sync(Source([row(1)]), send=expire)
        self.assertEqual(self.state.position(START).source_id, 0)
        self.run_sync(Source([row(1)]))
        self.assertEqual(self.sent, [1])

    def test_bad_order_range_type_and_page_size_fail_before_send(self):
        invalid = [[row(2), row(1)], [row(1), row(1)], [row(1, START + 300)],
                   [row(0)], [row(1, type=6.0)], [row(1, type=1)],
                   [row(1, id=True)], [row(i) for i in range(1, 502)]]
        for rows in invalid:
            with self.subTest(rows=len(rows)):
                with self.assertRaises(resume.StateError):
                    self.run_sync(Source([]) if not rows else type("Invalid", (), {"read": lambda *_, r=rows: r})())
                self.assertEqual(self.sent, [])
                self.assertEqual(self.state.position(START).source_id, 0)

    def test_bad_state_fields_version_binding_and_duplicate_keys(self):
        original = self.state.journal.read_bytes()
        for change in ({"version": 2}, {"source_id": True}, {"binding": "wrong"},
                       {"complete": 1}, {"extra": 1}, {"window": START + 1}):
            with self.subTest(change=change):
                data = json.loads(original)
                data.update(change)
                self.state.journal.write_text(json.dumps(data))
                with self.assertRaises(resume.StateError):
                    self.run_sync(Source([]))
        self.state.journal.write_bytes(original[:-2] + b',"version":1}\n')
        with self.assertRaises(resume.StateError):
            self.run_sync(Source([]))
        self.state.journal.write_bytes(original)

    def test_only_one_completed_previous_window_is_compatible(self):
        original = self.state.position(START)
        with self.state.locked():
            self.state.save_position(replace(original, window=START - 300, created_at=START - 300, complete=True))
        self.assertEqual(self.state.position(START), resume.Position.fresh(BINDING, START))
        with self.state.locked():
            self.state.save_position(replace(original, window=START - 600, created_at=START - 600, complete=True))
        with self.assertRaises(resume.StateError):
            self.state.position(START)

    def test_state_lock_refuses_concurrent_writer(self):
        other = resume.Files(self.state.root, BINDING)
        with self.state.locked():
            with self.assertRaises(BlockingIOError):
                with other.locked():
                    self.fail("second lock acquired")
            with self.assertRaises(resume.StateError):
                with self.state.locked():
                    self.fail("nested lock acquired")

    def test_symlink_and_oversized_state_fail_closed(self):
        outside = Path(self.tmp.name) / "unrelated"
        outside.write_text("keep")
        self.state.journal.unlink()
        self.state.journal.symlink_to(outside)
        with self.assertRaises(OSError):
            self.run_sync(Source([]))
        self.assertEqual(outside.read_text(), "keep")
        self.state.journal.unlink()
        self.state.journal.write_bytes(b"x" * 2049)
        with self.assertRaises(resume.StateError):
            self.run_sync(Source([]))

    def test_atomic_write_requires_lock(self):
        with self.assertRaises(resume.StateError):
            self.state.save_position(resume.Position.fresh(BINDING, START))

    def test_explicit_legacy_adoption_is_idempotent(self):
        self.state.journal.unlink()
        with self.assertRaises(resume.StateError):
            self.run_sync(Source([]))
        self.assertTrue(self.state.adopt_legacy())
        self.assertFalse(self.state.adopt_legacy())
        self.assertEqual(self.state.next_window(), START)

    def test_legacy_adoption_cannot_reset_wrong_binding(self):
        other = resume.Files(self.state.root, "another-source")
        with self.assertRaises(resume.StateError):
            other.adopt_legacy()
        self.assertEqual(self.state.position(START).binding, BINDING)

    def test_initialize_requires_recent_aligned_closed_window(self):
        for value in (None, True, START + 1, START - 86400, START + 600):
            fresh = resume.Files(Path(self.tmp.name) / ("init-" + str(value)), BINDING)
            with self.subTest(value=value), self.assertRaises(resume.StateError):
                fresh.initialize(value, NOW)
        with self.assertRaises(resume.StateError):
            self.state.initialize(START, NOW)

    def test_retry_exact_interrupted_initialization(self):
        state = resume.Files(Path(self.tmp.name) / "interrupted", BINDING)
        original = state._atomic
        def fail_parent(path, raw):
            if path == state.parent:
                raise OSError()
            original(path, raw)
        with patch.object(state, "_atomic", side_effect=fail_parent):
            with self.assertRaises(OSError):
                state.initialize(START, NOW)
        state.initialize(START, NOW)
        self.assertEqual(state.next_window(), START)
        self.assertEqual(state.position(START), resume.Position.fresh(BINDING, START))

    def test_late_row_needs_separate_backfill_not_false_completeness(self):
        self.run_sync(Source([]))
        result = self.run_sync(Source([row(1)]))
        self.assertEqual((result["pages"], result["rows"]), (0, 0))
        self.assertEqual(self.sent, [])

    def test_cache_missing_zero_creation_fallback_and_refund_sign(self):
        missing = collect.event(row(1))
        self.assertIsNone(missing["cache_read_tokens"])
        self.assertIsNone(missing["cache_write_tokens"])
        data = collect.event(row(2, type=6, quota=-17, cache_read="0", cache_creation="12"))
        self.assertEqual((data["event_type"], data["quota"], data["cache_read_tokens"], data["cache_write_tokens"]),
                         ("refund", -17, 0, 12))
        self.assertEqual(len(data), 18)
        self.assertEqual(collect.event(row(3, cache_write="0", cache_creation="12"))["cache_write_tokens"], 0)

    def test_adapter_validates_whole_page_before_partial_transmit(self):
        adapter = collect.Adapters({})
        adapter.post_group = lambda _: self.fail("invalid page partially sent")
        for invalid in (row(2, model_name="x" * 257), row(2, quota=True), row(2, channel_name="中" * 700)):
            with self.subTest(field=invalid["model_name"][:10]), self.assertRaises(resume.StateError):
                adapter.send_page([row(1), invalid])

    def test_adapter_chunks_bounded_groups_without_losing_records(self):
        adapter = collect.Adapters({})
        groups = []
        adapter.post_group = lambda bodies: groups.append(bodies)
        adapter.send_page([row(i, channel_name="x" * 2000) for i in range(1, 501)])
        self.assertGreater(len(groups), 1)
        self.assertTrue(all(sum(len(body.encode()) for body in group) <= collect.GROUP_BYTES for group in groups))
        self.assertEqual([json.loads(body)["source_log_id"] for group in groups for body in group], list(range(1, 501)))

    def test_go_archive_escaping_cannot_expand_a_record_past_16k(self):
        data = row(1, channel_name="&" * 2048, group="<" * 256,
                   model_name=">" * 256, request_id="&" * 256)
        self.assertLess(len(json.dumps(collect.event(data)).encode()), collect.RECORD_BYTES)
        with self.assertRaises(resume.StateError):
            collect.encoded_event(data)

    def test_partial_group_failure_does_not_checkpoint_sql_page(self):
        adapter = collect.Adapters({})
        sent = []
        def fail_second(bodies):
            if sent:
                raise TimeoutError()
            sent.extend(json.loads(body)["source_log_id"] for body in bodies)
        adapter.post_group = fail_second
        source = Source([row(i, channel_name="x" * 2000) for i in range(1, 501)])
        with self.assertRaises(TimeoutError):
            self.run_sync(source, send=adapter.send_page)
        self.assertGreater(len(sent), 0)
        self.assertEqual(self.state.position(START).source_id, 0)
        self.run_sync(source)
        self.assertEqual(set(sent + self.sent), set(range(1, 501)))

    def test_slow_group_sends_make_durable_progress_across_round_budgets(self):
        adapter = collect.Adapters({})
        source = Source([row(i, channel_name="x" * 2000) for i in range(1, 501)])
        ticks, sent = [0], []
        def slow_send(bodies):
            ticks[0] += 10  # Injected time, no real sleeping or cloud request.
            sent.extend(json.loads(body)["source_log_id"] for body in bodies)
        adapter.post_group = slow_send
        first = resume.sync(self.state, source.read, adapter.send_page, now=lambda: NOW,
                            clock=lambda: ticks[0], partition=adapter.partition)
        self.assertTrue(first["pending"])
        position = self.state.position(START)
        self.assertGreater(position.source_id, 0)
        self.assertLess(position.source_id, 500)
        self.assertEqual(self.state.next_window(), START)
        for _ in range(5):
            result = resume.sync(self.state, source.read, adapter.send_page, now=lambda: NOW,
                                 clock=lambda: ticks[0], partition=adapter.partition)
            if not result["pending"]:
                break
        self.assertFalse(result["pending"])
        self.assertEqual(sent, list(range(1, 501)))
        self.assertEqual(source.calls[1][3], position.source_id)
        self.assertEqual(self.state.next_window(), START + 300)

    def test_failed_subgroup_preserves_only_previous_acknowledged_subgroups(self):
        adapter = collect.Adapters({})
        source = Source([row(i, channel_name="x" * 2000) for i in range(1, 501)])
        sent, attempts = [], []
        def fail_second(bodies):
            attempts.append(1)
            if len(attempts) == 2:
                raise TimeoutError()
            sent.extend(json.loads(body)["source_log_id"] for body in bodies)
        adapter.post_group = fail_second
        with self.assertRaises(TimeoutError):
            self.run_sync(source, send=adapter.send_page, partition=adapter.partition)
        position = self.state.position(START)
        self.assertEqual(position.source_id, sent[-1])
        self.assertEqual(self.state.next_window(), START)
        self.run_sync(source, send=adapter.send_page, partition=adapter.partition)
        self.assertEqual(sent, list(range(1, 501)))

    def test_partition_cannot_drop_duplicate_reorder_or_late_validate_rows(self):
        for partition in (lambda rows: [], lambda rows: [rows[:-1]], lambda rows: [rows, rows],
                          lambda rows: [list(reversed(rows))], lambda rows: [rows, []]):
            with self.subTest(partition=partition):
                with self.assertRaises(resume.StateError):
                    self.run_sync(Source([row(1), row(2)]), partition=partition)
                self.assertEqual(self.sent, [])
        adapter = collect.Adapters({})
        with self.assertRaises(resume.StateError):
            self.run_sync(Source([row(1), row(2, model_name="x" * 257)]),
                          send=adapter.send_page, partition=adapter.partition)
        self.assertEqual(self.sent, [])

    def test_hard_budget_escapes_exception_retry_and_restores_timer(self):
        previous = signal.getsignal(signal.SIGALRM)
        with self.assertRaises(resume.RunDeadline):
            with collect.hard_budget():
                try:
                    signal.getsignal(signal.SIGALRM)(signal.SIGALRM, None)
                except Exception:
                    self.fail("SDK-style handler swallowed run deadline")
        self.assertEqual(signal.getitimer(signal.ITIMER_REAL)[0], 0)
        self.assertEqual(signal.getsignal(signal.SIGALRM), previous)

    def test_hard_budget_does_not_replace_another_timer(self):
        with patch.object(signal, "getitimer", return_value=(10, 0)):
            with self.assertRaises(resume.StateError):
                with collect.hard_budget():
                    self.fail("foreign timer accepted")

    def test_configuration_binding_changes_with_source_not_secret(self):
        config = Path(self.tmp.name) / "synthetic.json"
        config.write_text(json.dumps({"host": "synthetic.mysql.cnhk.rds.aliyuncs.com", "port": 3306}))
        env = {"HK_USAGE_DB_CONFIG": str(config), "HK_USAGE_SLS_PROJECT": "synthetic-project",
               "HK_USAGE_RAM_ROLE": "synthetic-role", "HK_USAGE_DB_SECRET_NAME": "synthetic-secret"}
        with patch.dict(os.environ, env):
            first = collect.configuration()["binding"]
            with patch.dict(os.environ, {"HK_USAGE_DB_SECRET_NAME": "rotated-secret"}):
                self.assertEqual(collect.configuration()["binding"], first)
            with patch.dict(os.environ, {"HK_USAGE_SLS_PROJECT": "other-project"}):
                self.assertNotEqual(collect.configuration()["binding"], first)

    def test_cli_error_does_not_print_secret_or_exception_body(self):
        output = io.StringIO()
        with patch.object(sys, "argv", ["collect.py", "sync"]), redirect_stdout(output):
            with patch.object(collect, "configuration", side_effect=RuntimeError("private-synthetic-secret")):
                self.assertEqual(collect.main(), 1)
        self.assertNotIn("private-synthetic-secret", output.getvalue())
        self.assertEqual(json.loads(output.getvalue())["error_type"], "RuntimeError")

    def test_query_budget_and_parameterization_are_unchanged(self):
        self.assertIn("MAX_EXECUTION_TIME(3000)", collect.USAGE_SQL)
        self.assertIn("ORDER BY l.created_at,l.id LIMIT %s", collect.USAGE_SQL)
        self.assertIn("l.type IN (2,6)", collect.USAGE_SQL)
        self.assertEqual(collect.USAGE_SQL.count("%s"), 6)
        self.assertEqual((resume.PAGE_SIZE, resume.MAX_PAGES, resume.MAX_WINDOWS), (500, 24, 4))
        for name in ("collect.py", "resume.py"):
            ast.parse((ROOT / name).read_text(), filename=name)

    def test_non_regular_state_file_is_rejected_without_blocking(self):
        self.state.journal.unlink()
        os.mkfifo(self.state.journal, 0o600)
        with self.assertRaises(resume.StateError):
            self.run_sync(Source([]))

    def test_sql_adapter_one_connection_read_only_and_keyset_parameters(self):
        executions, options = [], []
        cursor = types.SimpleNamespace()
        cursor.execute = lambda *args: executions.append(args)
        cursor.fetchall = lambda: [row(9)]
        class CursorContext:
            def __enter__(self):
                return cursor
            def __exit__(self, *args):
                return False
        connection = types.SimpleNamespace(cursor=CursorContext, close=lambda: None)
        driver = types.ModuleType("pymysql")
        driver.cursors = types.SimpleNamespace(DictCursor=object())
        driver.connect = lambda **kwargs: options.append(kwargs) or connection
        adapter = collect.Adapters({"host": "synthetic", "port": 3306})
        with patch.dict(sys.modules, {"pymysql": driver}):
            with patch.object(collect.ssl, "create_default_context", return_value="synthetic-tls"):
                with patch.object(collect, "reader_password", return_value="synthetic-secret"):
                    self.assertEqual(adapter.read_page(START, START + 300, START + 1, 8, 500), [row(9)])
                    adapter.read_page(START, START + 300, START + 1, 9, 500)
        self.assertEqual(len(options), 1)
        self.assertEqual(executions[0], ("SET SESSION TRANSACTION READ ONLY",))
        self.assertEqual(executions[1], (collect.USAGE_SQL, (START, START + 300, START + 1, START + 1, 8, 500)))
        self.assertEqual(options[0]["user"], "hk_usage_ro")
        self.assertEqual(options[0]["ssl"], "synthetic-tls")
        self.assertEqual((options[0]["connect_timeout"], options[0]["read_timeout"], options[0]["write_timeout"]), (5, 6, 6))

    def adapter_for_results(self, results):
        pages = iter(results)
        class CursorContext:
            def __enter__(self):
                return types.SimpleNamespace(execute=lambda *_: None, fetchall=lambda: next(pages))
            def __exit__(self, *_):
                return False
        adapter = collect.Adapters({})
        adapter.db = types.SimpleNamespace(cursor=CursorContext)
        return adapter

    def test_sql_adapter_empty_driver_tuple_finishes_empty_window(self):
        adapter = self.adapter_for_results([()])
        result = resume.sync(self.state, adapter.read_page, self.send,
                             now=lambda: NOW, clock=lambda: 0)
        self.assertEqual((result['windows'], result['pages'], result['rows']), (1, 1, 0))
        self.assertEqual(self.state.next_window(), START + 300)
        self.assertEqual(self.sent, [])

    def test_sql_adapter_mixed_rows_and_empty_driver_tuples_keep_progress(self):
        adapter = self.adapter_for_results([(row(1),), (), (), ()])
        result = resume.sync(self.state, adapter.read_page, self.send,
                             now=lambda: START + 1920, clock=lambda: 0)
        self.assertEqual((result['windows'], result['pages'], result['rows']), (4, 4, 1))
        self.assertTrue(result['pending'])
        self.assertEqual(self.state.next_window(), START + 1200)
        self.assertEqual(self.sent, [1])

    def test_sql_adapter_unexpected_result_types_still_fail_closed(self):
        before = self.state.journal.read_bytes()
        for value in (None, {'id': 1}, 'unexpected'):
            with self.subTest(value_type=type(value).__name__):
                adapter = self.adapter_for_results([value])
                with self.assertRaises(resume.StateError):
                    resume.sync(self.state, adapter.read_page, self.send,
                                now=lambda: NOW, clock=lambda: 0)
                self.assertEqual(self.state.next_window(), START)
                self.assertEqual(self.state.journal.read_bytes(), before)
                self.assertEqual(self.sent, [])

    def test_sls_adapter_envelope_source_and_public_timeout(self):
        calls, requests = [], []
        class Item:
            def set_time(self, value):
                self.time = value
            def set_contents(self, value):
                self.contents = dict(value)
        client = types.SimpleNamespace(put_logs=lambda req: requests.append(req) or
                                       types.SimpleNamespace(get_request_id=lambda: "synthetic-request"))
        sdk = types.ModuleType("aliyun.log")
        sdk.LogClient = lambda *args, **kwargs: calls.append((args, kwargs)) or client
        sdk.LogItem = Item
        sdk.PutLogsRequest = lambda *args: args
        adapter = collect.Adapters({"project": "synthetic-project"})
        credentials = {"AccessKeyId": "synthetic-id", "AccessKeySecret": "synthetic-secret", "SecurityToken": "synthetic-sts"}
        with patch.dict(sys.modules, {"aliyun": types.ModuleType("aliyun"), "aliyun.log": sdk}):
            with patch.object(collect, "role_credentials", return_value=credentials):
                adapter.send_page([row(1)])
                adapter.send_page([row(2)])
        self.assertEqual(len(calls), 1)
        self.assertEqual(client.timeout, 5)
        self.assertEqual(calls[0][1]["source"], "aliyun-hk")
        self.assertEqual(requests[0][:4], ("synthetic-project", "hk-usage", "hk-usage", "aliyun-hk"))
        self.assertEqual(requests[0][4][0].contents["record_kind"], "usage")
        self.assertEqual(json.loads(requests[0][4][0].contents["usage_json"])["source_log_id"], 1)

    def test_hard_budget_setup_failure_restores_signal_handler(self):
        previous = signal.getsignal(signal.SIGALRM)
        with patch.object(signal, "setitimer", side_effect=[OSError(), (0, 0)]):
            with self.assertRaises(OSError):
                with collect.hard_budget():
                    self.fail("timer setup did not fail")
        self.assertEqual(signal.getsignal(signal.SIGALRM), previous)

    def test_cli_close_failure_is_redacted(self):
        output = io.StringIO()
        adapter = types.SimpleNamespace(read_page=lambda *_: [], send_page=lambda _: None, partition=lambda rows: [rows],
                                        close=lambda: (_ for _ in ()).throw(OSError("private-synthetic-secret")))
        with patch.object(sys, "argv", ["collect.py", "sync"]), redirect_stdout(output):
            with patch.object(collect, "configuration", return_value={"binding": BINDING}):
                with patch.object(collect, "Adapters", return_value=adapter):
                    with patch.dict(os.environ, {"HK_USAGE_STATE_DIR": str(self.state.root)}):
                        with patch.object(collect, "sync", return_value={"pending": False}):
                            self.assertEqual(collect.main(), 1)
        self.assertNotIn("private-synthetic-secret", output.getvalue())
        self.assertEqual(json.loads(output.getvalue().splitlines()[-1])["phase"], "close")

    def test_cli_rejects_from_time_on_sync_or_adopt_before_configuration(self):
        for mode in ("sync", "adopt"):
            with self.subTest(mode=mode), patch.object(sys, "argv", ["collect.py", mode, "--from-time", str(START)]):
                with patch.object(collect, "configuration", side_effect=AssertionError("configuration read")):
                    with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as caught:
                        collect.main()
                    self.assertEqual(caught.exception.code, 2)

    def test_actual_alarm_interrupts_blocking_process_without_sdk_or_network(self):
        script = '''
import socket, time
import collect, resume
socket.socket = lambda *a, **k: (_ for _ in ()).throw(AssertionError("network forbidden"))
try:
    with collect.hard_budget(0.02):
        while True:
            try:
                time.sleep(10)
            except Exception:
                pass
except resume.RunDeadline:
    raise SystemExit(72)
raise AssertionError("deadline did not interrupt")
'''
        child = subprocess.run([sys.executable, "-B", "-c", script], capture_output=True, text=True, timeout=5,
                               env={"PYTHONPATH": str(ROOT), "PYTHONDONTWRITEBYTECODE": "1"})
        self.assertEqual(child.returncode, 72, child.stderr)

    def test_real_process_exit_after_page_and_window_commits(self):
        script = r'''
import json, os, socket, sys
from pathlib import Path
from test_resume import Source, row, START, NOW, BINDING
import resume
socket.socket = lambda *a, **k: (_ for _ in ()).throw(AssertionError("network forbidden"))
root, phase = Path(sys.argv[1]), sys.argv[2]
state = resume.Files(root, BINDING)
original = state._atomic
def interrupted(path, raw):
    original(path, raw)
    if path == state.journal:
        p = json.loads(raw)
        if (phase == "page" and p["source_id"] == 500) or (phase == "complete" and p["complete"]):
            os._exit(71)
    if path == state.parent and phase == "parent":
        os._exit(71)
state._atomic = interrupted
def send(rows):
    with open(root / "synthetic-acks", "a") as out:
        out.write("".join(str(r["id"]) + "\n" for r in rows))
        out.flush()
        os.fsync(out.fileno())
resume.sync(state, Source([row(i) for i in range(1, 602)]).read, send, now=lambda: NOW, clock=lambda: 0)
raise AssertionError("crash point not reached")
'''
        env = {"PYTHONPATH": str(ROOT) + os.pathsep + str(ROOT / "tests"),
               "PYTHONDONTWRITEBYTECODE": "1", "PATH": os.environ.get("PATH", "")}
        for phase in ("page", "complete", "parent"):
            with self.subTest(phase=phase):
                state = resume.Files(Path(self.tmp.name) / ("child-" + phase), BINDING)
                state.initialize(START, NOW)
                child = subprocess.run([sys.executable, "-B", "-c", script, str(state.root), phase],
                                       env=env, capture_output=True, text=True, timeout=5)
                self.assertEqual(child.returncode, 71, child.stderr)
                acks = [int(s) for s in (state.root / "synthetic-acks").read_text().splitlines()]
                source = Source([row(i) for i in range(1, 602)])
                resumed = []
                resume.sync(state, source.read, lambda rows: resumed.extend(r["id"] for r in rows),
                            now=lambda: NOW, clock=lambda: 0)
                self.assertEqual(acks + resumed, list(range(1, 602)))
                self.assertEqual(state.next_window(), START + 300)


if __name__ == "__main__":
    unittest.main()
