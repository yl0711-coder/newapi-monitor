"""Offline checks for balances and log details."""
import json
from pathlib import Path
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import collect
from collect import DETAIL_PAGE, FIRST_HOUR
from resume import Files


def row(log_id, at, kind=2, other=None, **more):
    return {"id": log_id, "created_at": at, "type": kind, "user_id": 4, "token_id": 8, "group": "g", "model_name": "m",
            "request_id": "r", "quota": 5, "prompt_tokens": 1, "completion_tokens": 2, "use_time": 3, "is_stream": 1,
            "content": "", "other": json.dumps(other or {}), **more}


class Case(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory(prefix="hk-details-")
        self.addCleanup(folder.cleanup)
        self.state, self.sent, self.rows, self.clock = Files(folder.name, "b"), [], [], 0
        self.at = FIRST_HOUR + 3600

    def send(self, body):
        self.sent.append(json.loads(body))


class DetailTests(Case):
    def read(self, start, end, at, log_id, size):
        rows = [r for r in self.rows if start <= r["created_at"] < end and (r["created_at"], r["id"]) > (at, log_id)]
        return sorted(rows, key=lambda r: (r["created_at"], r["id"]))[:size]

    def round(self, send=None):
        return collect.detail_round(self.state, self.read, send or self.send, 45, now=lambda: self.at, clock=lambda: self.clock)

    def logs(self):
        return [x for s in self.sent for x in s["logs"]]

    def test_internal_data_stays_behind(self):
        self.rows = [row(1, FIRST_HOUR, other={"frt": 9, "admin_info": {"use_channel": ["secret"], "quota_saturation": 1}, "channel_name": "secret", "is_model_mapped": True, "upstream_model_name": "secret",
                                               "request_conversion": ["x"], "future": "secret"}),
                     row(2, FIRST_HOUR, 1, {"op": {"action": "user.quota_override", "params": {"from": 1, "to": 2, "target_username": "secret"}},
                                           "admin_info": {"admin_username": "secret"}}, is_stream=None, use_time=None, content="c")]
        self.assertEqual(self.round(), "sent:2")
        self.assertNotIn("secret", json.dumps(self.sent))
        a, b = self.logs()
        self.assertEqual(json.loads(a["other"]), {"frt": 9, "quota_saturation": True})
        self.assertEqual((a["is_stream"], a["use_time"]), (True, 3))
        self.assertEqual(json.loads(b["other"]), {"op": {"action": "user.quota_override", "params": {"from": 1, "to": 2}}})
        self.assertEqual((b["is_stream"], b["use_time"], b["content"]), (None, None, "c"))

    def test_history_and_new_logs_are_sent_once(self):
        self.at = FIRST_HOUR + 20 * 86400
        self.rows = [row(i, FIRST_HOUR + i * 3000) for i in range(1, 550)]
        while self.round() != "sent:0":
            pass
        self.rows.append(row(900, self.at - 200))
        self.assertEqual(self.round(), "sent:0")  # its window is still open
        self.at += 600
        self.assertEqual(self.round(), "sent:1")
        self.assertEqual([x["id"] for x in self.logs()], list(range(1, 550)) + [900])

    def test_full_page_and_same_second(self):
        self.rows = [row(i, FIRST_HOUR + 7) for i in range(1, 2 * DETAIL_PAGE + 1)]
        self.assertEqual(self.round(), "sent:%d" % (2 * DETAIL_PAGE))
        self.assertEqual(self.round(), "sent:0")

    def test_failed_send_resumes_after_the_last_group(self):
        self.rows = [row(i, FIRST_HOUR + i, content="<" * 8000) for i in range(1, 6)]
        def second_fails(body):
            if self.sent:
                raise OSError("host=private")
            self.send(body)
        self.assertEqual(self.round(second_fails), "failed:OSError")
        self.round()
        self.assertEqual([x["id"] for x in self.logs()], [1, 2, 3, 4, 5])
        self.assertTrue(all(collect.escaped_size(s) < 256 * 1024 for s in self.sent))

    def test_no_time_and_bad_json(self):
        self.clock = 40
        self.assertEqual(self.round(), "deferred")
        self.assertEqual([collect.public_other(x, 2) for x in (None, "", "bad", "[]", '{"expr_b64":"%s"}' % ("a" * 9000))], [""] * 5)

    def test_query_reads_no_address_or_channel(self):
        self.assertNotRegex(collect.DETAIL_SQL, r"\bip\b|channel|username|token_name")


class AccountTests(Case):
    def test_snapshot(self):
        rows = {"users": [{"id": 4, "quota": -5, "used_quota": 7, "created_at": 1}],
                "tokens": [{"id": 8, "user_id": 4, "group": None, "used_quota": 7, "deleted": 0}]}
        go = lambda: collect.account_round(self.state, lambda: rows, self.send, 45, now=lambda: self.at, clock=lambda: 0)
        self.assertEqual([go(), go()], ["sent", "unchanged"])
        self.assertEqual(self.sent, [{"schema_version": 1, "record_kind": "accounts", "site_id": "aliyun-hk", "captured_at": self.at,
                                      "users": rows["users"], "tokens": [{"id": 8, "user_id": 4, "group": "", "used_quota": 7, "deleted": False}]}])
        rows["users"][0]["quota"] = -6
        self.assertEqual(go(), "sent")
        rows["users"] = []
        self.assertEqual(go(), "failed:StateError")

    def test_queries_read_no_secret(self):
        self.assertNotRegex(" ".join(collect.ACCOUNTS_SQL.values()), r"key|password|email|access_token|SELECT \*")


if __name__ == "__main__":
    unittest.main()
