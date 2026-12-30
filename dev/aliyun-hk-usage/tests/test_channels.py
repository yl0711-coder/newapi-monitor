"""Offline checks for the channel list snapshot."""
import json
from pathlib import Path
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import collect
from resume import Files, StateError

ROWS = [{"id": 1, "name": "渠道 <A>", "status": 1, "base_url": "https://user:secret@API.Example.com:8443/v1?key=x"},
        {"id": 4, "name": None, "status": 2, "base_url": None}]


class ChannelTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory(prefix="hk-channels-")
        self.addCleanup(folder.cleanup)
        self.state, self.sent, self.at, self.rows = Files(folder.name, "b"), [], 10000, ROWS

    def round(self, send=None, clock=0):
        return collect.channel_round(self.state, lambda: self.rows, send or self.sent.append, 45,
                                     now=lambda: self.at, clock=lambda: clock)

    def test_only_the_host_leaves_the_process(self):
        self.assertEqual(self.round(), "sent")
        self.assertNotIn("secret", self.sent[0])
        self.assertNotIn("key=x", self.sent[0])
        self.assertEqual(json.loads(self.sent[0]), {
            "schema_version": 1, "record_kind": "channels", "site_id": "aliyun-hk", "captured_at": 10000,
            "channels": [{"id": 1, "name": "渠道 <A>", "status": 1, "host": "api.example.com"},
                         {"id": 4, "name": "", "status": 2, "host": ""}]})

    def test_hosts(self):
        for raw, want in {"api.example.cn/v1": "api.example.cn", "//h.example.": "h.example", " http://10.0.0.1:3000 ": "10.0.0.1",
                          "https://[::1]:80/": "::1", "https://[bad": "", "https://ex ample.com": "", "": ""}.items():
            self.assertEqual(collect.channel_host(raw), want, raw)

    def test_sends_on_change_or_hourly_only(self):
        self.round()
        self.at += 300
        self.assertEqual(self.round(), "unchanged")
        self.rows = [dict(ROWS[0], status=3), ROWS[1]]
        self.assertEqual(self.round(), "sent")
        self.at += collect.CHANNELS_REPEAT
        self.assertEqual(self.round(), "sent")
        self.assertEqual(len(self.sent), 3)

    def test_failure_is_reported_retried_and_never_raised(self):
        def broken(_body):
            raise OSError("host=private")
        self.assertEqual(self.round(broken), "failed:OSError")
        self.assertEqual(self.round(), "sent")
        (self.state.root / "channels.json").write_text("[]")
        self.assertEqual(self.round(), "sent")

    def test_empty_cut_off_or_disordered_lists_are_refused(self):
        many = [dict(ROWS[0], id=i + 1) for i in range(collect.MAX_CHANNELS + 1)]
        for rows in ([], many, [ROWS[1], ROWS[0]], [dict(ROWS[0], status=None)]):
            with self.assertRaises(StateError):
                collect.channel_list(rows)
        self.assertEqual(len(collect.channel_list(many[:-1])), collect.MAX_CHANNELS)

    def test_no_time_left_defers_without_reading(self):
        self.assertEqual(self.round(clock=40), "deferred")
        self.assertEqual(self.sent, [])

    def test_query_reads_four_columns_and_no_key(self):
        columns = collect.CHANNELS_SQL.split("*/")[1].split("FROM")[0]
        self.assertEqual([c.strip() for c in columns.split(",")], ["id", "name", "status", "base_url"])


if __name__ == "__main__":
    unittest.main()
