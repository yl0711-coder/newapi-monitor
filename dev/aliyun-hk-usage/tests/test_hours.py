"""Offline checks for the hourly totals and price ratios."""
import json
from pathlib import Path
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import collect
from collect import FIRST_HOUR, HOUR, HOUR_AGAIN, HOUR_SETTLE
from resume import Files


def row(log_id, at, kind=2, quota=10, **other):
    values = {"group_ratio": "3.5", "user_group_ratio": "-1", "billing_source": '"wallet"', "wallet_quota_deducted": None, **other}
    return {"id": log_id, "created_at": at, "type": kind, "quota": quota, **values}


class HourTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory(prefix="hk-hours-")
        self.addCleanup(folder.cleanup)
        self.state, self.sent, self.rows, self.clock = Files(folder.name, "b"), [], [], 0
        self.at = FIRST_HOUR + HOUR + HOUR_SETTLE

    def read(self, start, end, at, log_id, size):
        rows = [r for r in self.rows if start <= r["created_at"] < end and (r["created_at"], r["id"]) > (at, log_id)]
        return sorted(rows, key=lambda r: (r["created_at"], r["id"]))[:size]

    def round(self, send=None):
        return collect.hour_round(self.state, self.read, send or (lambda b: self.sent.append(json.loads(b))), 45,
                                  now=lambda: self.at, clock=lambda: self.clock)

    def progress(self):
        return json.loads((self.state.root / "hours.json").read_text())

    def test_totals_and_ratios_of_one_hour(self):
        self.rows = [row(9, FIRST_HOUR + 5, quota=7), row(8, FIRST_HOUR + 6, 6, 3, group_ratio=None, billing_source="null",
                                                       user_group_ratio='"x"', wallet_quota_deducted="12"),
                     row(10, FIRST_HOUR + HOUR)]
        self.assertEqual(self.round(), "sent:1")
        self.assertEqual(self.sent, [{
            "schema_version": 1, "record_kind": "hours", "site_id": "aliyun-hk", "captured_at": self.at, "hour_start": FIRST_HOUR,
            "consume_count": 1, "consume_quota": 7, "refund_count": 1, "refund_quota": 3, "max_id": 9,
            "pricing": [{"id": 9, "group_ratio": "3.5", "user_group_ratio": "-1", "billing_source": "wallet", "wallet_quota_deducted": None},
                        {"id": 8, "group_ratio": None, "user_group_ratio": None, "billing_source": None, "wallet_quota_deducted": 12}]}])

    def test_open_hours_wait_and_empty_hours_are_sent(self):
        self.at -= 1
        self.assertEqual(self.round(), "sent:0")
        self.at += 1
        self.assertEqual(self.round(), "sent:1")
        self.assertEqual((self.sent[0]["max_id"], self.sent[0]["pricing"]), (0, []))
        self.assertEqual(self.round(), "sent:0")

    def test_every_hour_is_read_again_after_a_day(self):
        self.round()
        self.at = FIRST_HOUR + HOUR + HOUR_AGAIN
        self.rows = [row(5, FIRST_HOUR + 1)]
        while self.round() != "sent:0":
            pass
        hours = [s["hour_start"] for s in self.sent]
        self.assertEqual(hours.count(FIRST_HOUR), 2)
        self.assertEqual([s["consume_count"] for s in self.sent if s["hour_start"] == FIRST_HOUR], [0, 1])
        self.assertEqual(len(hours), len(set(hours)) + 1)

    def test_history_is_caught_up_in_order_and_read_once(self):
        self.at = FIRST_HOUR + 30 * HOUR + HOUR_AGAIN
        self.assertEqual(self.round(), "sent:12")
        self.assertEqual(self.progress(), {"first": FIRST_HOUR + 12 * HOUR, "again": FIRST_HOUR + 12 * HOUR})
        while self.round() != "sent:0":
            pass
        hours = [s["hour_start"] for s in self.sent]
        self.assertEqual(hours, list(range(FIRST_HOUR, hours[-1] + 1, HOUR)))
        self.assertEqual(self.progress()["again"], FIRST_HOUR + 30 * HOUR)

    def test_failed_send_repeats_the_hour(self):
        def broken(_body):
            raise OSError("host=private")
        self.assertEqual(self.round(broken), "failed:OSError")
        self.assertEqual(self.round(), "sent:1")
        (self.state.root / "hours.json").write_text('{"first":5}')
        self.assertEqual(self.round(), "sent:1")

    def test_busy_hour_is_paged_and_sent_in_parts(self):
        self.rows = [row(i, FIRST_HOUR + i // 10) for i in range(1, 4502)]
        self.assertEqual(self.round(), "sent:1")
        self.assertEqual([len(s["pricing"]) for s in self.sent], [500] * 9 + [1])
        self.assertEqual({(s["consume_count"], s["max_id"]) for s in self.sent}, {(4501, 4501)})
        self.assertEqual(len({p["id"] for s in self.sent for p in s["pricing"]}), 4501)

    def test_no_time_left_keeps_progress(self):
        self.clock = 40
        self.assertEqual(self.round(), "pending:0")
        self.assertEqual(self.sent, [])
        self.assertFalse((self.state.root / "hours.json").exists())

    def test_part_stays_within_one_transport_group(self):
        wide = row(2**63 - 1, FIRST_HOUR, group_ratio="1" * 20 + "." + "1" * 20, user_group_ratio="1" * 20 + "." + "1" * 20,
                   billing_source='"' + "w" * 64 + '"', wallet_quota_deducted="1" * 18)
        self.assertLessEqual(len(collect.hour_bodies([wide] * 500, FIRST_HOUR, self.at)[0]), 256 * 1024)
        self.assertLessEqual(len(collect.hour_bodies([row(2**40, FIRST_HOUR)] * 500, FIRST_HOUR, self.at)[0]), collect.GROUP_BYTES)

    def test_query_reads_only_four_values_of_other(self):
        columns = collect.HOUR_SQL.split("*/")[1].split("FROM")[0]
        self.assertEqual(sorted(__import__("re").findall(r"\$\.(\w+)", columns)),
                         ["billing_source", "group_ratio", "user_group_ratio", "wallet_quota_deducted"])


if __name__ == "__main__":
    unittest.main()
