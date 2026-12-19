"""Offline fork of a quiesced Monitor main/facts pair. Not a live SQLite copier.

The release controller owns the exclusive deployment lock, writer fencing,
mount checks, traffic gate and old snapshot reference. A fresh journal directory
is required per attempt. Never infer authorization to commit from a timer.
"""
import hashlib
import json
import math
import os
import sqlite3
import stat
import time
from contextlib import closing

from monitor_release_fastpath import APP_STORE_ROLES, COPY_CHUNK, MARKER, _copy_hashed
from monitor_release_reference import atomic_control, read_control

PAIR = tuple(APP_STORE_ROLES)
TRIPLE = PAIR + ("token-meter.db",)
ROLES = {**APP_STORE_ROLES, "token-meter.db": "token_meter"}


def decision_limit(recovery, forward, margin=60):
    if not all(math.isfinite(x) and x > 0 for x in (recovery, forward, margin)):
        raise ValueError("invalid timing")
    limit = 600 - max(recovery, forward) - margin
    if margin < 60 or limit <= 0:
        raise ValueError("insufficient outage reserve")
    return limit


def rehearsal_cutoff(rollback_ms, resume_ms):
    """For a matching offline drill only. Both timings include data checks.

    Round the worse path up with 25% headroom, to a minimum minute. This
    reserve is in addition to the fixed safety minute in decision_limit.
    Missing measurements cannot be interpreted as a zero-cost restart.
    """
    def reserve(samples):
        if not samples or any(type(t) is not int or not 0 < t <= 600000 for t in samples):
            raise ValueError("missing or invalid complete rehearsal timings")
        # 4000 ms measured -> 5 seconds reserved. Round up, never truncate.
        return max(60, ((max(samples) + 3999) // 4000) * 5)

    return decision_limit(reserve(rollback_ms), reserve(resume_ms))


def _directory(path):
    if path.resolve(strict=True) != path or not path.is_dir():
        raise ValueError("noncanonical directory")
    s = path.stat()
    return [s.st_dev, s.st_ino]


def frozen(root, stores=PAIR):
    if stores not in (PAIR, TRIPLE):
        raise ValueError("unsupported cold store layout")
    identity = _directory(root)
    members = {p.name for p in root.iterdir()}
    scratch = root / ".portal-export-tmp"
    if scratch.name in members:
        _directory(scratch)
        if any(scratch.iterdir()):
            raise ValueError("pending portal export")
        members.remove(scratch.name)
    controls = {name + ".monitor-clean-shutdown.json" for name in PAIR}
    # The application writes clean-shutdown markers only for main and facts.
    if members not in (set(stores), set(stores) | controls):
        raise ValueError("not cold: missing stores, unexpected members or sidecars")
    result = {"directory": identity}
    for name in stores:
        s = (root / name).lstat()
        if not stat.S_ISREG(s.st_mode) or s.st_nlink != 1 or s.st_size < 512:
            raise ValueError("unsafe database")
        result[name] = [s.st_dev, s.st_ino, s.st_size, s.st_ctime_ns, s.st_mtime_ns]
        marker = name + ".monitor-clean-shutdown.json"
        if marker in members:
            raw, info = read_control(root / marker)
            doc = json.loads(raw)
            main = doc["main"]
            if not (info.st_nlink == 1 and doc["version"] == 1 and doc["created_at"]
                    and doc["validation"] == "clean_shutdown" and doc["path"] == "/data/" + name
                    and main["present"] is True and main["size_bytes"] == s.st_size
                    and main["mod_time_ns"] == s.st_mtime_ns and doc["wal"]["present"] is False):
                raise ValueError("inconsistent clean shutdown proof")
            result[marker] = [info.st_ino, info.st_ctime_ns, hashlib.sha256(raw).hexdigest()]
    return result


def _record(root, name, obj):
    _directory(root)
    atomic_control(root / name, (json.dumps(obj, sort_keys=True) + "\n").encode(),
                   (os.geteuid(), os.getegid()), new=True)


def _load(root, name):
    return json.loads(read_control(root / name)[0])


def freeze(journal, old, target, *, stores=PAIR):
    ids = [_directory(p) for p in (journal, old, target)]
    paths = (journal, old, target)
    if any(p in q.parents for p in paths for q in paths):
        raise ValueError("nested volume roots")
    if len({tuple(i) for i in ids}) != 3 or any(target.iterdir()) or any(journal.iterdir()):
        raise ValueError("need separate, empty journal and target")
    _record(journal, "frozen", {"old": frozen(old, stores), "target": ids[2]})


def matches(journal, old, target):
    record = _load(journal, "frozen")
    # Derive all later checks from the frozen record, never from whatever
    # subset happens to remain on disk during recovery.
    stores = TRIPLE if "token-meter.db" in record["old"] else PAIR
    if record != {"old": frozen(old, stores), "target": _directory(target)}:
        raise ValueError("original or target changed")
    return stores


def _identity(path):
    s = path.lstat()
    if not stat.S_ISREG(s.st_mode) or s.st_nlink != 1:
        raise ValueError("not a private database file")
    return [s.st_dev, s.st_ino, s.st_size, s.st_ctime_ns, s.st_mtime_ns]


def check_closed_copy(path, deadline):
    """Only for a fenced, unwritten destination. Never use on a live WAL."""
    if path.name not in ROLES or path.resolve(strict=True) != path:
        raise ValueError("invalid member")
    def capture():
        if not math.isfinite(deadline) or time.monotonic() >= deadline:
            raise TimeoutError("copy integrity deadline")
        if any(os.path.lexists(str(path)+s) for s in ("-wal", "-shm", "-journal")):
            raise ValueError("SQLite sidecar")
        return _identity(path)
    ident = capture()
    started = time.monotonic()
    stamp = int(time.time())
    with closing(sqlite3.connect(path.as_uri()+"?mode=ro&immutable=1", uri=True, timeout=1)) as db:
        db.set_progress_handler(lambda: int(time.monotonic() >= deadline), 10000)
        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA cache_size=-8192")
        db.execute("PRAGMA mmap_size=2147418112")
        if db.execute("PRAGMA quick_check").fetchmany(2) != [("ok",)]:
            raise ValueError("copy quick_check failed")
    if capture() != ident:
        raise ValueError("copy changed during quick_check")
    return {"role": ROLES[path.name], "source_file": path.name,
            "inode": ident[1], "checked_at_unix": stamp, "quick_check": "ok",
            "identity": ident, "elapsed_seconds": round(time.monotonic()-started, 3)}


def _release_source_cache(path):
    """Best effort only, for a quiesced, private source after its copy is durable."""
    if not hasattr(os, "posix_fadvise") or not hasattr(os, "POSIX_FADV_DONTNEED"):
        return
    # Reclaim only this member, not the entire host's cache. The next pass
    # reads the destination in order and then quick_checks it in page order.
    with path.open("rb") as f:
        try:
            os.posix_fadvise(f.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
        except OSError:
            pass  # An unsupported hint must never substitute for verification.


def fork_pair(journal, old, target, deadline, *, check_target=False):
    stores = matches(journal, old, target)
    if stores == TRIPLE and not check_target:
        raise ValueError("three-store copy requires all destination checks")
    if any(target.iterdir()) or os.path.lexists(journal / "decision"):
        raise ValueError("not a fresh attempt")
    manifest = {}
    proofs = {}
    for name in stores:
        if not math.isfinite(deadline) or time.monotonic() >= deadline:
            raise TimeoutError("copy deadline")
        src, dst = old / name, target / name
        meta = _copy_hashed(src, dst)
        if check_target:
            _release_source_cache(src)
        digest = hashlib.sha256()
        with dst.open("rb") as f:
            s = src.stat()
            out = os.fstat(f.fileno())
            if out.st_nlink != 1 or out.st_size != s.st_size:
                raise ValueError("copy verification failed")
            if (out.st_uid, out.st_gid) != (s.st_uid, s.st_gid):
                os.fchown(f.fileno(), s.st_uid, s.st_gid)
            os.fsync(f.fileno())
            ident = _identity(dst)
            while True:
                chunk = f.read(COPY_CHUNK)
                if not chunk:
                    break
                if time.monotonic() >= deadline:
                    raise TimeoutError("readback deadline")
                digest.update(chunk)
        if digest.hexdigest() != meta["sha256"] or s.st_size != meta["bytes"] or _identity(dst) != ident:
            raise ValueError("copy verification failed")
        if check_target:
            proof = check_closed_copy(dst, deadline)
            if proof["identity"] != ident:
                raise ValueError("copy changed after readback")
            proofs[name] = proof
        manifest[name] = meta
    fd = os.open(target, os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    matches(journal, old, target)
    end = frozen(target, stores)
    if any(end[n] != proof["identity"] for n, proof in proofs.items()):
        raise ValueError("verified member replaced")
    _record(journal, "copied", {"files": manifest, "target": end, "proofs": proofs})


def require_copy(journal, old, target):
    stores = matches(journal, old, target)
    if _load(journal, "copied")["target"] != frozen(target, stores) or os.path.lexists(journal / "decision"):
        raise ValueError("not safe to start candidate")
    return stores


def publish_copy_checks(journal, old, target, backup, deadline):
    """Publish only fresh checks from this fork to its empty backup volume."""
    stores = require_copy(journal, old, target)
    root = _directory(backup)
    if (any(backup.iterdir()) or any(root == _directory(p) or backup in p.parents
                                   or p in backup.parents for p in (journal, old, target))):
        raise ValueError("not a dedicated empty backup directory")
    doc = _load(journal, "copied")
    now = int(time.time())
    if set(doc.get("proofs", {})) != set(stores):
        raise ValueError("missing target checks")
    entries = []
    for name in stores:
        e = doc["proofs"][name]
        if not (e["identity"] == doc["target"][name] and e["inode"] == e["identity"][1]
                and e["source_file"] == name and e["role"] == ROLES[name]
                and 0 <= now - e["checked_at_unix"] < 1140 and e["quick_check"] == "ok"):
            raise ValueError("invalid target proof")
        # The app's pre-migration snapshot protocol covers main/facts only.
        # Token's independent proof stays in the release journal.
        if name in PAIR:
            entries.append({k:e[k] for k in ("role","source_file","inode","checked_at_unix","quick_check")})
    marker = {"format_version":1, "created_at_unix":now, "force_fresh_snapshot":True,
              "preflight_integrity":entries}
    require_copy(journal, old, target)
    if not math.isfinite(deadline) or time.monotonic() >= deadline:
        raise TimeoutError("publish deadline")
    if _directory(backup) != root:
        raise ValueError("backup changed")
    s = backup.stat()
    atomic_control(backup / MARKER, json.dumps(marker).encode(), (s.st_uid,s.st_gid), new=True)
    return {k:v["elapsed_seconds"] for k,v in doc["proofs"].items()}


def decide(journal, old, target, action, deadline, *, verified=False):
    """Persist the one-way fence *before* any external writer or old restart."""
    stores = matches(journal, old, target)
    if action == "commit":
        if not verified or not math.isfinite(deadline) or time.monotonic() >= deadline:
            raise ValueError("no timely acceptance")
        copied = _load(journal, "copied")
        if set(copied["files"]) != set(stores):
            raise ValueError("missing copy evidence")
        for name in stores:
            info = (target / name).lstat()
            if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or
                    [info.st_dev, info.st_ino] != copied["target"][name][:2]):
                raise ValueError("candidate database replaced")
    elif action != "rollback":
        raise ValueError("unknown decision")
    _record(journal, "decision", {"action": action})


def require_rollback(journal, old, target):
    matches(journal, old, target)
    if _load(journal, "decision") != {"action": "rollback"}:
        raise ValueError("commit possible: do not revert")
