#!/usr/bin/env python3
"""Independent HK usage collector. Import is offline; CLI actions are explicit."""
import argparse
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import ssl
import subprocess
import time
import urllib.parse
import urllib.request

from resume import Files, IO_RESERVE, RunDeadline, RUN_SECONDS, StateError, WINDOW, sync

SITE = "aliyun-hk"
LOGSTORE = "hk-usage"
REGION = "cn-hongkong"
GROUP_BYTES = 128 * 1024
RECORD_BYTES = 16 * 1024

USAGE_SQL = """
SELECT /*+ MAX_EXECUTION_TIME(3000) */ l.id,l.created_at,l.type,l.user_id,
       l.token_id,l.channel_id,l.`group`,l.model_name,l.request_id,
       l.quota,l.prompt_tokens,l.completion_tokens,c.name AS channel_name,
       JSON_EXTRACT(IF(JSON_VALID(l.other),l.other,'{}'),'$.cache_tokens') AS cache_read,
       JSON_EXTRACT(IF(JSON_VALID(l.other),l.other,'{}'),'$.cache_write_tokens') AS cache_write,
       JSON_EXTRACT(IF(JSON_VALID(l.other),l.other,'{}'),'$.cache_creation_tokens') AS cache_creation
FROM newapi.logs AS l LEFT JOIN newapi.channels AS c ON c.id=l.channel_id
WHERE l.created_at >= %s AND l.created_at < %s AND l.type IN (2,6)
  AND (l.created_at > %s OR (l.created_at = %s AND l.id > %s))
ORDER BY l.created_at,l.id LIMIT %s
"""

# The whole channel list, never the key or any other column. base_url is only
# reduced to its host name here and does not leave this process.
MAX_CHANNELS = 1000
CHANNELS_BYTES = 256 * 1024
CHANNELS_REPEAT = 3300  # Resend an unchanged list hourly, as proof it is current.
CHANNELS_SQL = """
SELECT /*+ MAX_EXECUTION_TIME(3000) */ id,name,status,base_url
FROM newapi.channels ORDER BY id LIMIT %s
"""

# Names of all users, so one can be picked before the first call, and of the
# tokens that have usage: no key, e-mail or balance.
# Newest first, because Monitor keeps names it has already seen.
MAX_NAMES = 5000
NAMES_SQL = {
    "users": """
SELECT /*+ MAX_EXECUTION_TIME(3000) */ u.id,u.username AS name FROM newapi.users AS u
ORDER BY u.id DESC LIMIT %s
""",
    "tokens": """
SELECT /*+ MAX_EXECUTION_TIME(3000) */ t.id,t.name FROM newapi.tokens AS t
WHERE EXISTS (SELECT 1 FROM newapi.logs AS l WHERE l.token_id=t.id)
ORDER BY t.id DESC LIMIT %s
"""}

# One closed hour: what Monitor needs to prove its copy is complete, and the
# price ratios of each record. Only four values are taken out of `other`.
FIRST_HOUR = 1796572800  # 2026-12-07 00:00 Beijing, the day the site was first used.
HOUR = 3600
HOUR_SETTLE = 600
HOUR_AGAIN = 86400  # Read each hour once more, for records written late.
HOURS_PER_RUN = 12
HOUR_PAGE = 2000
MAX_HOUR_ROWS = 50000
HOUR_PRICING = 500  # ratios in one record
HOUR_SQL = """
SELECT /*+ MAX_EXECUTION_TIME(3000) */ l.id,l.created_at,l.type,l.quota,
       JSON_EXTRACT(IF(JSON_VALID(l.other),l.other,'{}'),'$.group_ratio') AS group_ratio,
       JSON_EXTRACT(IF(JSON_VALID(l.other),l.other,'{}'),'$.user_group_ratio') AS user_group_ratio,
       JSON_EXTRACT(IF(JSON_VALID(l.other),l.other,'{}'),'$.billing_source') AS billing_source,
       JSON_EXTRACT(IF(JSON_VALID(l.other),l.other,'{}'),'$.wallet_quota_deducted') AS wallet_quota_deducted
FROM newapi.logs AS l
WHERE l.created_at >= %s AND l.created_at < %s AND l.type IN (2,6)
  AND (l.created_at > %s OR (l.created_at = %s AND l.id > %s))
ORDER BY l.created_at,l.id LIMIT %s
"""

# Balances and lifetime totals; no token key, password, e-mail or address.
ACCOUNTS_SQL = {
    "users": """
SELECT /*+ MAX_EXECUTION_TIME(3000) */ id,quota,used_quota,created_at FROM newapi.users ORDER BY id LIMIT %s
""",
    "tokens": """
SELECT /*+ MAX_EXECUTION_TIME(3000) */ id,user_id,`group`,used_quota,deleted_at IS NOT NULL AS deleted
FROM newapi.tokens ORDER BY id LIMIT %s
"""}

# What a customer may see of each log, and the logs that are not usage.
DETAIL_STEP = 21600
DETAIL_STEPS = 24
DETAIL_PAGE = 200
DETAIL_BYTES = 100 * 1024
DETAIL_TEXT = 8 * 1024
DETAIL_SQL = """
SELECT /*+ MAX_EXECUTION_TIME(3000) */ id,created_at,type,user_id,token_id,`group`,model_name,request_id,
       quota,prompt_tokens,completion_tokens,use_time,is_stream,content,other
FROM newapi.logs
WHERE created_at >= %s AND created_at < %s AND type BETWEEN 1 AND 6
  AND (created_at > %s OR (created_at = %s AND id > %s))
ORDER BY created_at,id LIMIT %s
"""
# The only keys of `other` that leave this process. admin_info, channel data,
# the upstream's model name and anything unknown stay behind.
OTHER_KEYS = frozenset("""
frt model_price model_ratio completion_ratio group_ratio user_group_ratio cache_ratio cache_tokens cache_write_tokens
cache_creation_tokens cache_creation_ratio cache_creation_tokens_5m cache_creation_ratio_5m cache_creation_tokens_1h
cache_creation_ratio_1h input_tokens_total image image_ratio image_output audio ws claude audio_input audio_output
text_input text_output audio_ratio audio_completion_ratio audio_input_price audio_input_token_count
audio_input_seperate_price web_search web_search_call_count web_search_price file_search file_search_call_count
file_search_price image_generation_call image_generation_call_count image_generation_call_price tool_surcharges
billing_mode billing_source billing_unit expr_b64 matched_tier request_rules other_ratios usage_semantic
violation_fee_code quota_saturation reasoning_effort
is_system_prompt_overwritten stream_status is_task task_id reason subscription_id subscription_plan_id
subscription_plan_title subscription_pre_consumed subscription_post_delta subscription_consumed subscription_remain
subscription_total subscription_used wallet_quota_deducted
""".split())
OP_PARAMS = ("from", "to", "quota", "target_user_id")


def required(name):
    value = os.environ.get(name, "")
    if not value or value != value.strip() or len(value) > 256:
        raise StateError("required configuration is absent or invalid")
    return value


def role_credentials(cfg):
    metadata = "http://100.100.100.200/latest"
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    request = urllib.request.Request(metadata + "/api/token", method="PUT",
                                    headers={"X-aliyun-ecs-metadata-token-ttl-seconds": "120"})
    with opener.open(request, timeout=3) as response:
        token = response.read(4096).decode()
    request = urllib.request.Request(metadata + "/meta-data/ram/security-credentials/" + cfg["role"],
                                    headers={"X-aliyun-ecs-metadata-token": token})
    with opener.open(request, timeout=3) as response:
        credentials = json.load(response)
    if credentials.get("Code") != "Success":
        raise StateError("ECS role credentials unavailable")
    return credentials


class Adapters:
    def __init__(self, cfg):
        self.cfg = cfg
        self.db = None
        self.client = None

    def connection(self):
        if self.db is None:
            import pymysql  # Installed separately on the collecting host, not by this program.
            tls = ssl.create_default_context(cafile=os.environ.get("HK_USAGE_DB_CA", "/etc/nexusapi-hk-usage/ca.pem"))
            self.db = pymysql.connect(
                host=self.cfg["host"], port=self.cfg["port"], user="hk_usage_ro",
                password=reader_password(self.cfg), database="newapi", charset="utf8mb4",
                autocommit=True, ssl=tls, connect_timeout=5, read_timeout=6, write_timeout=6,
                cursorclass=pymysql.cursors.DictCursor,
            )
            with self.db.cursor() as cursor:
                cursor.execute("SET SESSION TRANSACTION READ ONLY")
        return self.db

    def read_page(self, start, end, at, log_id, size):
        with self.connection().cursor() as cursor:
            cursor.execute(USAGE_SQL, (start, end, at, at, log_id, size))
            rows = cursor.fetchall()
            # PyMySQL DictCursor keeps an empty MySQL result as (), while
            # populated results are lists. Normalize only the driver sequence;
            # unexpected return types must still fail transport validation.
            return list(rows) if isinstance(rows, tuple) else rows

    def read_channels(self):
        with self.connection().cursor() as cursor:
            cursor.execute(CHANNELS_SQL, (MAX_CHANNELS + 1,))
            return list(cursor.fetchall())

    def send_channels(self, body):
        self.post_group([body], "channels")

    def read_names(self):
        out = {}
        for kind, sql in NAMES_SQL.items():
            with self.connection().cursor() as cursor:
                cursor.execute(sql, (MAX_NAMES,))
                out[kind] = list(cursor.fetchall())
        return out

    def send_names(self, body):
        self.post_group([body], "names")

    def read_hour_page(self, start, end, at, log_id, size):
        with self.connection().cursor() as cursor:
            cursor.execute(HOUR_SQL, (start, end, at, at, log_id, size))
            return list(cursor.fetchall())

    def send_hour(self, body):
        self.post_group([body], "hours")

    def read_accounts(self):
        out = {}
        for kind, sql in ACCOUNTS_SQL.items():
            with self.connection().cursor() as cursor:
                cursor.execute(sql, (MAX_NAMES + 1,))
                out[kind] = list(cursor.fetchall())
        return out

    def send_accounts(self, body):
        self.post_group([body], "accounts")

    def read_detail_page(self, start, end, at, log_id, size):
        with self.connection().cursor() as cursor:
            cursor.execute(DETAIL_SQL, (start, end, at, at, log_id, size))
            return list(cursor.fetchall())

    def send_details(self, body):
        self.post_group([body], "details")

    def post_group(self, bodies, kind="usage"):
        from aliyun.log import LogClient, LogItem, PutLogsRequest
        if self.client is None:
            credentials = role_credentials(self.cfg)
            self.client = LogClient(
                "https://cn-hongkong-intranet.log.aliyuncs.com",
                credentials["AccessKeyId"], credentials["AccessKeySecret"],
                securityToken=credentials["SecurityToken"], source=SITE,
            )
            self.client.timeout = 5
        items = []
        arrived = int(time.time())
        for body in bodies:
            item = LogItem()
            item.set_time(arrived)
            item.set_contents([("record_kind", kind), ("usage_json", body)])
            items.append(item)
        request = PutLogsRequest(self.cfg["project"], LOGSTORE, "hk-usage", SITE, items)
        return self.client.put_logs(request).get_request_id()

    def send_page(self, rows):
        # Validate the entire SQL page before any partial group can leave.
        bodies = [encoded_event(row) for row in rows]
        group, size = [], 0
        for body in bodies:
            length = len(body.encode("utf-8"))
            if group and size + length > GROUP_BYTES:
                self.post_group(group)
                group, size = [], 0
            group.append(body)
            size += length
        if group:
            self.post_group(group)

    def partition(self, rows):
        # Finish validation before returning any group to the checkpoint loop.
        bodies = [encoded_event(row) for row in rows]
        groups, group, size = [], [], 0
        for row, body in zip(rows, bodies):
            length = len(body.encode("utf-8"))
            if group and size + length > GROUP_BYTES:
                groups.append(group)
                group, size = [], 0
            group.append(row)
            size += length
        if group:
            groups.append(group)
        return groups

    def close(self):
        if self.db is not None:
            self.db.close()


@contextmanager
def hard_budget(seconds=RUN_SECONDS):
    if not 0 < seconds <= RUN_SECONDS:
        raise StateError("invalid collector time budget")
    def expired(_signum, _frame):
        raise RunDeadline()
    previous = signal.getsignal(signal.SIGALRM)
    if signal.getitimer(signal.ITIMER_REAL)[0]:
        raise StateError("collector requires its own timer")
    signal.signal(signal.SIGALRM, expired)
    try:
        signal.setitimer(signal.ITIMER_REAL, seconds)
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("initialize", "adopt", "sync"))
    parser.add_argument("--from-time", type=int)
    args = parser.parse_args()
    if args.from_time is not None and args.mode != "initialize":
        parser.error("--from-time is only valid for initialize, not backfill")
    adapter = None
    try:
        deadline = time.monotonic() + RUN_SECONDS
        with hard_budget():
            cfg = configuration()
            state = Files(os.environ.get("HK_USAGE_STATE_DIR", "/var/lib/nexusapi-hk-usage"), cfg["binding"])
            if args.mode == "initialize":
                state.initialize(args.from_time, int(time.time()))
                report = {"initialized": True}
            elif args.mode == "adopt":
                report = {"adopted": state.adopt_legacy()}
            else:
                adapter = Adapters(cfg)
                report = sync(state, adapter.read_page, adapter.send_page, deadline=deadline,
                              partition=adapter.partition)
                if os.environ.get("HK_USAGE_CHANNELS") == "1":
                    report["channels"] = channel_round(state, adapter.read_channels, adapter.send_channels, deadline)
                if os.environ.get("HK_USAGE_NAMES") == "1":
                    report["names"] = name_round(state, adapter.read_names, adapter.send_names, deadline)
                if os.environ.get("HK_USAGE_ACCOUNTS") == "1":
                    report["accounts"] = account_round(state, adapter.read_accounts, adapter.send_accounts, deadline)
                if os.environ.get("HK_USAGE_DETAILS") == "1":
                    report["details"] = detail_round(state, adapter.read_detail_page, adapter.send_details, deadline)
                if os.environ.get("HK_USAGE_HOURS") == "1":
                    report["hours"] = hour_round(state, adapter.read_hour_page, adapter.send_hour, deadline)
        print(json.dumps({"mode": args.mode, **report}))
        return 0
    except RunDeadline:
        print(json.dumps({"mode": args.mode, "pending": True, "reason": "run_budget_exhausted"}))
        return 0
    except Exception as error:
        out = {"mode": args.mode, "error_type": type(error).__name__}
        if isinstance(error, StateError):
            out["reason"] = str(error)
        print(json.dumps(out))
        return 1
    finally:
        if adapter is not None:
            try:
                adapter.close()
            except Exception as error:
                # Driver error strings may contain connection details.
                print(json.dumps({"mode": args.mode, "phase": "close", "error_type": type(error).__name__}))
                return 1


def configuration():
    cfg = json.loads(Path(os.environ.get("HK_USAGE_DB_CONFIG", "/etc/nexusapi-hk-usage/db.json")).read_text())
    if (not re.fullmatch(r"[a-z0-9-]+\.mysql\.cnhk\.rds\.aliyuncs\.com", cfg["host"])
            or type(cfg["port"]) is not int or not 1 <= cfg["port"] <= 65535):
        raise StateError("unexpected Hong Kong source endpoint")
    cfg.update(project=required("HK_USAGE_SLS_PROJECT"), role=required("HK_USAGE_RAM_ROLE"),
               secret=required("HK_USAGE_DB_SECRET_NAME"))
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]{1,61}[a-z0-9]", cfg["project"]):
        raise StateError("unexpected SLS project")
    identity = {key: cfg[key] for key in ("host", "port", "project")}
    identity.update(site=SITE, logstore=LOGSTORE, database="newapi", user="hk_usage_ro")
    cfg["binding"] = hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()
    return cfg


def number(value):
    if value is None or not re.fullmatch(r"[0-9]{1,16}", str(value)):
        return None
    return int(value)


def event(row):
    write = number(row["cache_write"])
    if write is None:
        write = number(row["cache_creation"])
    return {"schema_version": 1, "record_kind": "usage", "site_id": SITE,
            "source_log_id": row["id"], "created_at": row["created_at"],
            "event_type": {2: "consume", 6: "refund"}[row["type"]],
            "user_id": row["user_id"], "token_id": row["token_id"],
            "channel_id": row["channel_id"], "channel_name": row["channel_name"],
            "group": row["group"], "model": row["model_name"], "request_id": row["request_id"],
            "quota": row["quota"], "prompt_tokens": row["prompt_tokens"],
            "completion_tokens": row["completion_tokens"],
            "cache_read_tokens": number(row["cache_read"]), "cache_write_tokens": write}


def channel_host(raw):
    """Host name only: no scheme, port, path, query or user information."""
    raw = (raw or "").strip()
    if not raw:
        return ""
    if raw.startswith("//"):
        raw = "https:" + raw
    elif "://" not in raw:
        raw = "https://" + raw
    try:
        host = (urllib.parse.urlsplit(raw).hostname or "").rstrip(".").lower()
    except ValueError:
        return ""
    return host if re.fullmatch(r"[a-z0-9._:-]{1,253}", host) else ""


def channel_list(rows):
    # An empty or cut-off list would mark live channels as deleted downstream.
    if not 0 < len(rows) <= MAX_CHANNELS:
        raise StateError("unexpected channel list size")
    out, last = [], 0
    for row in rows:
        name = row["name"] or ""
        if (type(row["id"]) is not int or row["id"] <= last or type(row["status"]) is not int
                or not 0 <= row["status"] <= 99 or not isinstance(name, str) or len(name.encode("utf-8")) > 2048):
            raise StateError("invalid source channel")
        last = row["id"]
        out.append({"id": last, "name": name, "status": row["status"], "host": channel_host(row["base_url"])})
    return out


def channel_round(state, read, send, deadline, *, now=time.time, clock=time.monotonic):
    """Send the channel list when it changed or an hour passed."""
    return snapshot_round(state, "channels", lambda: {"channels": channel_list(read())}, send, deadline, now, clock)


def name_list(rows):
    out, last = [], 0
    for row in reversed(rows):
        if type(row["id"]) is not int or row["id"] <= last:
            raise StateError("invalid source name")
        last = row["id"]
        name = row["name"] or ""
        if isinstance(name, str) and len(name.encode("utf-8")) <= 2048:
            out.append({"id": last, "name": name})
    return out


def name_lists(rows):
    names = {kind: name_list(rows[kind]) for kind in NAMES_SQL}
    while escaped_size(names) + 512 > CHANNELS_BYTES:
        longest = max(names, key=lambda kind: escaped_size(names[kind]))
        names[longest] = names[longest][len(names[longest]) // 10 + 1:]  # drop the oldest
    return names


def escaped_size(value):
    # Fully escaped is the longest form the receiver can store.
    text = json.dumps(value)
    return len(text) + 5 * sum(text.count(c) for c in "&<>")


def name_round(state, read, send, deadline, *, now=time.time, clock=time.monotonic):
    return snapshot_round(state, "names", lambda: name_lists(read()), send, deadline, now, clock)


def snapshot_round(state, kind, content, send, deadline, now, clock):
    """Runs after usage and never fails it: the result is only a word in the
    report, and Monitor shows how old its newest list is.
    """
    if clock() + IO_RESERVE >= deadline:
        return "deferred"
    try:
        lists = content()
        at = int(now())
        digest = hashlib.sha256(json.dumps(lists, sort_keys=True).encode()).hexdigest()
        with state.locked():
            path = state.root / (kind + ".json")
            try:
                sent = json.loads(state._small(path, 512) or b"{}")
                fresh = sent.get("digest") == digest and 0 <= at - sent.get("sent_at", 0) < CHANNELS_REPEAT
            except (ValueError, AttributeError, TypeError):
                fresh = False  # Only a repeat marker: losing it costs one extra send.
            if fresh:
                return "unchanged"
            body = json.dumps({"schema_version": 1, "record_kind": kind, "site_id": SITE,
                               "captured_at": at, **lists}, ensure_ascii=False, separators=(",", ":"))
            if escaped_size(lists) + 512 > CHANNELS_BYTES:
                raise StateError("list exceeds receiver contract")
            send(body)
            state._atomic(path, json.dumps({"digest": digest, "sent_at": at}).encode() + b"\n")
        return "sent"
    except Exception as error:
        return "failed:" + type(error).__name__


def json_text(value, pattern):
    """The source's own text of one JSON value, or None if it is absent or odd."""
    return value if isinstance(value, str) and re.fullmatch(pattern, value) else None


def pricing(row):
    ratio = r"-?[0-9]{1,20}(\.[0-9]{1,20})?([eE][+-]?[0-9]{1,3})?"
    source = json_text(row["billing_source"], r'"[A-Za-z0-9_.-]{1,64}"')
    wallet = json_text(row["wallet_quota_deducted"], r"-?[0-9]{1,18}")
    return {"id": row["id"], "group_ratio": json_text(row["group_ratio"], ratio),
            "user_group_ratio": json_text(row["user_group_ratio"], ratio),
            "billing_source": source and source[1:-1],
            "wallet_quota_deducted": None if wallet is None else int(wallet)}


def hour_bodies(rows, hour, at):
    """Totals and ratios come from the same rows, so they cannot disagree."""
    totals = {"consume_count": 0, "consume_quota": 0, "refund_count": 0, "refund_quota": 0, "max_id": 0}
    for row in rows:
        if type(row["id"]) is not int or row["id"] <= 0 or type(row["quota"]) is not int:
            raise StateError("invalid source integer")
        kind = {2: "consume", 6: "refund"}[row["type"]]
        totals[kind + "_count"] += 1
        totals[kind + "_quota"] += row["quota"]
        totals["max_id"] = max(totals["max_id"], row["id"])
    parts = [rows[i:i + HOUR_PRICING] for i in range(0, len(rows), HOUR_PRICING)] or [[]]
    return [json.dumps({"schema_version": 1, "record_kind": "hours", "site_id": SITE, "captured_at": at, "hour_start": hour,
                        **totals, "pricing": [pricing(row) for row in part]}, separators=(",", ":")) for part in parts]


def hour_rows(read, hour, spare):
    """Every record of the hour, or None when the time budget ends first."""
    rows, last = [], (hour, 0)
    while spare():
        page = read(hour, hour + HOUR, *last, HOUR_PAGE)
        for row in page:
            key = (row["created_at"], row["id"])
            if key <= last or not hour <= key[0] < hour + HOUR:
                raise StateError("source hour violates the keyset contract")
            last = key
        rows += page
        if len(rows) > MAX_HOUR_ROWS:
            raise StateError("source hour is too large")
        if len(page) < HOUR_PAGE:
            return rows
    return None


def hour_progress(raw):
    """first: next hour never sent; again: next hour to read a second time."""
    try:
        p = json.loads(raw or b"{}")
        first, again = p["first"], p["again"]
        if all(type(x) is int and x % HOUR == 0 for x in (first, again)) and FIRST_HOUR <= again <= first:
            return first, again
    except (ValueError, KeyError, TypeError):
        pass
    return FIRST_HOUR, FIRST_HOUR  # Sending an hour again is harmless.


def hour_round(state, read, send, deadline, *, now=time.time, clock=time.monotonic):
    """Send closed hours in order, starting with the site's first day, so the
    history needs no separate job. Like the lists it never fails usage.
    """
    done = 0
    spare = lambda: clock() + IO_RESERVE < deadline
    try:
        with state.locked():
            path = state.root / "hours.json"
            first, again = hour_progress(state._small(path, 512))
            for _ in range(HOURS_PER_RUN):
                at = int(now())
                if first + HOUR + HOUR_SETTLE <= at:
                    hour = first
                elif again < first and again + HOUR + HOUR_AGAIN <= at:
                    hour = again
                else:
                    break
                rows = hour_rows(read, hour, spare)
                if rows is None:
                    return "pending:%d" % done
                for body in hour_bodies(rows, hour, at):
                    if not spare():
                        return "pending:%d" % done
                    send(body)
                if hour == first:
                    first += HOUR
                    if again == hour and hour + HOUR + HOUR_AGAIN <= at:
                        again = first  # Already old enough: one reading is both.
                else:
                    again += HOUR
                state._atomic(path, json.dumps({"first": first, "again": again}).encode() + b"\n")
                done += 1
        return "sent:%d" % done
    except Exception as error:
        return "failed:" + type(error).__name__


def account_lists(rows):
    # A cut-off list would remove live balances downstream.
    if not rows["users"] or max(map(len, rows.values())) > MAX_NAMES:
        raise StateError("unexpected account list size")
    out = {"users": [{key: row[key] for key in ("id", "quota", "used_quota", "created_at")} for row in rows["users"]],
           "tokens": [{"id": row["id"], "user_id": row["user_id"], "group": row["group"] or "",
                       "used_quota": row["used_quota"], "deleted": bool(row["deleted"])} for row in rows["tokens"]]}
    if any(type(v) is not int for u in out["users"] for v in u.values()):
        raise StateError("invalid source account")
    return out


def account_round(state, read, send, deadline, *, now=time.time, clock=time.monotonic):
    return snapshot_round(state, "accounts", lambda: account_lists(read()), send, deadline, now, clock)


def public_other(raw, kind):
    """The customer's part of `other` as JSON text; empty when there is none."""
    try:
        source = json.loads(raw or "{}")
    except ValueError:
        return ""
    if not isinstance(source, dict):
        return ""
    out = {key: value for key, value in source.items() if key in OTHER_KEYS}
    admin = source.get("admin_info")
    if isinstance(admin, dict) and "quota_saturation" in admin:
        out["quota_saturation"] = True  # that it happened, not the values
    if isinstance(source.get("content_parts"), list):
        out["content_parts"] = source["content_parts"]
    if kind != 2:
        op = source.get("op")
        if isinstance(op, dict) and isinstance(op.get("params"), dict):
            out["op"] = {"action": op.get("action"), "params": {k: op["params"][k] for k in OP_PARAMS if k in op["params"]}}
    text = json.dumps(out, ensure_ascii=False, separators=(",", ":")) if out else ""
    return text if len(text.encode("utf-8")) <= DETAIL_TEXT else ""


def cut(text, limit):
    return (text or "").encode("utf-8")[:limit].decode("utf-8", "ignore")


def log_detail(row):
    return {"id": row["id"], "created_at": row["created_at"], "type": row["type"], "user_id": row["user_id"],
            "token_id": row["token_id"] or 0, "group": cut(row["group"], 256), "model": cut(row["model_name"], 256),
            "request_id": cut(row["request_id"], 256), "quota": row["quota"] or 0,
            "prompt_tokens": row["prompt_tokens"] or 0, "completion_tokens": row["completion_tokens"] or 0,
            "use_time": row["use_time"], "is_stream": None if row["is_stream"] is None else bool(row["is_stream"]),
            "content": cut(row["content"], DETAIL_TEXT), "other": public_other(row["other"], row["type"])}


def detail_groups(rows):
    """Split a page so that each record also fits after the receiver escapes it."""
    groups, size = [], 0
    for row in rows:
        item = log_detail(row)
        length = escaped_size(item) + 1
        if not groups or size + length > DETAIL_BYTES:
            groups.append([])
            size = 0
        groups[-1].append(item)
        size += length
    return groups


def detail_round(state, read, send, deadline, *, now=time.time, clock=time.monotonic):
    """Follow the log by (time, ID) from the site's first day. Never fails usage;
    a record without details is shown as not recorded.
    """
    sent = 0
    if clock() + IO_RESERVE >= deadline:
        return "deferred"
    try:
        closed = (int(now()) - 120) // WINDOW * WINDOW
        with state.locked():
            path = state.root / "details.json"
            try:
                p = json.loads(state._small(path, 512) or b"{}")
                at, log_id = p["at"], p["id"]
                if type(at) is not int or type(log_id) is not int or at < FIRST_HOUR or log_id < 0:
                    raise ValueError
            except (ValueError, KeyError, TypeError):
                at, log_id = FIRST_HOUR, 0  # Sending a log again is harmless.
            for _ in range(DETAIL_STEPS):
                end = min(at + DETAIL_STEP, closed)
                if at >= end:
                    break
                if clock() + IO_RESERVE >= deadline:
                    return "pending:%d" % sent
                rows = read(at, end, at, log_id, DETAIL_PAGE)
                keys = [(at, log_id)] + [(row["created_at"], row["id"]) for row in rows]
                if any(a >= b for a, b in zip(keys, keys[1:])) or keys[-1][0] >= end:
                    raise StateError("source page violates the keyset contract")
                for group in detail_groups(rows):
                    if clock() + IO_RESERVE >= deadline:
                        return "pending:%d" % sent
                    send(json.dumps({"schema_version": 1, "record_kind": "details", "site_id": SITE,
                                     "captured_at": int(now()), "logs": group}, ensure_ascii=False, separators=(",", ":")))
                    sent += len(group)
                    at, log_id = group[-1]["created_at"], group[-1]["id"]
                    state._atomic(path, json.dumps({"at": at, "id": log_id}).encode() + b"\n")
                if len(rows) < DETAIL_PAGE:
                    at, log_id = end, 0
                    state._atomic(path, json.dumps({"at": at, "id": log_id}).encode() + b"\n")
        return "sent:%d" % sent
    except Exception as error:
        return "failed:" + type(error).__name__


def encoded_event(row):
    data = event(row)
    integer_keys = ("source_log_id", "created_at", "user_id", "token_id", "channel_id",
                    "quota", "prompt_tokens", "completion_tokens")
    for key in integer_keys:
        value = data[key]
        lower = -(2**63) if key == "quota" else (1 if key in ("source_log_id", "created_at") else 0)
        if type(value) is not int or not lower <= value <= 2**63 - 1:
            raise StateError("invalid source integer")
    for key, limit in (("group", 256), ("model", 256), ("request_id", 256), ("channel_name", 2048)):
        value = data[key]
        if key == "channel_name" and value is None:
            continue
        if not isinstance(value, str) or len(value.encode("utf-8")) > limit or (key == "model" and not value):
            raise StateError("invalid source text")
    body = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
    # The receiver's Go encoder escapes HTML and U+2028/2029 when archiving.
    # Check its encoded length too, or a source-valid record could poison a batch.
    archived = body
    for literal, escaped in (("&", "\\u0026"), ("<", "\\u003c"), (">", "\\u003e"),
                             ("\u2028", "\\u2028"), ("\u2029", "\\u2029")):
        archived = archived.replace(literal, escaped)
    if max(len(body.encode("utf-8")), len(archived.encode("utf-8"))) > RECORD_BYTES:
        raise StateError("record exceeds receiver contract")
    return body


def reader_password(cfg):
    result = subprocess.run(
        [os.environ.get("HK_USAGE_ALIYUN_CLI", "/usr/local/bin/aliyun"), "oos", "GetSecretParameter",
         "--mode", "EcsRamRole", "--ram-role-name", cfg["role"], "--region", REGION,
         "--RegionId", REGION, "--Name", cfg["secret"], "--WithDecryption", "true",
         "--read-timeout", "8", "--connect-timeout", "5"],
        capture_output=True, timeout=18, check=False,
    )
    if result.returncode:
        raise StateError("reader authentication failed")
    value = json.loads(result.stdout)["Parameter"]["Value"]
    if not re.fullmatch(r"[A-Za-z0-9_!$%()+\-=]{24,64}", value):
        raise StateError("unexpected reader secret format")
    return value


if __name__ == "__main__":
    raise SystemExit(main())
