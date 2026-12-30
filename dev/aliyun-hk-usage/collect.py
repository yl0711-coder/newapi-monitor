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

from resume import Files, IO_RESERVE, RunDeadline, RUN_SECONDS, StateError, sync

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
