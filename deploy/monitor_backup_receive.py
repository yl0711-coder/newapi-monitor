#!/usr/bin/env python3
"""Receive short-term Monitor backup sets. Installed as an SSH forced command.

usage: monitor_backup_receive.py ROOT [KEEP]   (request in SSH_ORIGINAL_COMMAND)
  put SET FILE   store one stream in the private incoming directory
  commit SET     verify every member against the manifest, publish, keep newest KEEP
  status         list published sets
  bput KIND NAME FILE / bcommit KIND NAME / bstatus KIND
                 the same for a bundle: a release backup or the agent data
  bget KIND NAME FILE
                 send one member of a published bundle back, for a restore
A set is visible under sets/ only after full verification. Nothing outside ROOT
is touched, and older sets are removed only after a newer one was published.
"""
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys

SET = r"[0-9]{8}-[0-9]{6}\.[0-9]{9}"
MEMBERS = {"main": "monitor-main.db.zst", "facts": "monitor-facts.db.zst",
           "token_meter": "monitor-token-meter.db.zst"}
MANIFEST = "backup-set.json"
BUNDLE = "bundle.json"
NAME = r"[A-Za-z0-9][A-Za-z0-9._-]{0,100}"
KINDS = {"release": 3, "referral": 7}  # bundles kept per kind
CHUNK = 1 << 20


def guard(root):
    s = os.statvfs(root)
    if s.f_bavail <= (s.f_blocks + 4) // 5:
        raise ValueError("receiver disk would exceed the 80% watermark")


def space(root):
    """Room below the watermark, and what the next release and daily backup need.

    Both arrive complete before the oldest copy goes, so they need extra room.
    A quarter is added because the databases grow.
    """
    s = os.statvfs(root)
    largest = []
    for kind in ("sets", "release"):
        folder = root / kind
        sizes = [sum(f.stat().st_size for f in d.iterdir() if f.is_file())
                 for d in folder.iterdir() if d.is_dir()] if folder.is_dir() else []
        largest.append(max(sizes, default=0))
    return {"room": max(0, (s.f_bavail - (s.f_blocks + 4) // 5) * s.f_frsize), "need": sum(largest) * 5 // 4}


def sync_dir(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def put(root, set_id, name, stream):
    if name not in (MANIFEST, *MEMBERS.values()):
        raise ValueError("unexpected file name")
    return store(root, root / "incoming", set_id, name, stream, name == MANIFEST)


def store(root, incoming, set_id, name, stream, small):
    # One sender: anything left from another interrupted set is not a backup.
    for other in incoming.iterdir():
        if other.name != set_id:
            shutil.rmtree(other)
    (incoming / set_id).mkdir(mode=0o700, exist_ok=True)
    part = incoming / set_id / (name + ".part")
    part.unlink(missing_ok=True)
    limit = 1 << 20 if small else None
    size = 0
    try:
        with part.open("xb") as f:
            while data := stream.read(CHUNK):
                size += len(data)
                if limit and size > limit:
                    raise ValueError("manifest too large")
                if size % (64 * CHUNK) < len(data):
                    guard(root)
                f.write(data)
            f.flush()
            os.fsync(f.fileno())
    except BaseException:
        part.unlink(missing_ok=True)
        raise
    os.replace(part, incoming / set_id / name)
    return {"stored": name, "bytes": size}


def check_member(path, label, size, sha):
    count, digest = 0, hashlib.sha256()
    with subprocess.Popen(["zstd", "-q", "-d", "-c", str(path)], stdout=subprocess.PIPE) as p:
        while data := p.stdout.read(CHUNK):
            count += len(data)
            digest.update(data)
        if p.wait() != 0:
            raise ValueError(f"{label}: decompression failed")
    if count != size or digest.hexdigest() != sha:
        raise ValueError(f"{label}: length or SHA-256 does not match the manifest")


def verify_bundle(directory, kind, name):
    raw = (directory / BUNDLE).read_bytes()
    m = json.loads(raw)
    if (m["format"], m["kind"], m["name"]) != (1, kind, name) or not m["members"]:
        raise ValueError("manifest does not describe this bundle")
    if {p.name for p in directory.iterdir()} != {BUNDLE, *(f + ".zst" for f in m["members"])}:
        raise ValueError("incomplete or unexpected bundle contents")
    for file, want in m["members"].items():
        check_member(directory / (file + ".zst"), file, want["bytes"], want["sha256"])
    return hashlib.sha256(raw).hexdigest()


def bundles(root, kind):
    """Published bundles in the order they arrived; names carry no usable order."""
    base = root / kind
    found = [p for p in base.iterdir() if re.fullmatch(NAME, p.name)] if base.is_dir() else []
    return [p.name for p in sorted(found, key=lambda p: (p / BUNDLE).stat().st_mtime_ns)]


def bundle_commit(root, kind, name):
    target = root / kind / name
    if target.exists():
        return {"verified": name, "manifest_sha256": verify_bundle(target, kind, name), "bundles": bundles(root, kind)}
    source = root / f"incoming-{kind}" / name
    sha = verify_bundle(source, kind, name)
    (root / kind).mkdir(mode=0o700, exist_ok=True)
    os.rename(source, target)
    sync_dir(root / kind)
    for old in bundles(root, kind)[:-KINDS[kind]]:
        if old != name:
            shutil.rmtree(root / kind / old)
    return {"verified": name, "manifest_sha256": sha, "bundles": bundles(root, kind)}


def verify(directory, set_id):
    raw = (directory / MANIFEST).read_bytes()
    manifest = json.loads(raw)
    if manifest["set_id"] != set_id or manifest["version"] != 2:
        raise ValueError("manifest does not describe this set")
    if {p.name for p in directory.iterdir()} != {MANIFEST, *MEMBERS.values()}:
        raise ValueError("incomplete or unexpected set contents")
    for role, name in MEMBERS.items():
        check_member(directory / name, role, manifest[role]["bytes"], manifest[role]["sha256"])
    return hashlib.sha256(raw).hexdigest()


def published(root):
    return sorted(p.name for p in (root / "sets").iterdir() if re.fullmatch(SET, p.name))


def commit(root, set_id, keep):
    target = root / "sets" / set_id
    if target.exists():
        return {"verified": set_id, "manifest_sha256": verify(target, set_id), "sets": published(root)}
    source = root / "incoming" / set_id
    sha = verify(source, set_id)
    os.rename(source, target)
    sync_dir(root / "sets")
    names = published(root)
    # set_id is a UTC timestamp, so name order is time order. Never remove the new set.
    for old in names[:-keep]:
        if old != set_id:
            shutil.rmtree(root / "sets" / old)
    return {"verified": set_id, "manifest_sha256": sha, "sets": published(root)}


def main(argv, request, stream):
    root, keep = Path(argv[0]).resolve(strict=True), int(argv[1]) if len(argv) > 1 else 3
    if keep < 1 or root.stat().st_uid != os.geteuid() or root.stat().st_mode & 0o077:
        raise ValueError("insecure receiver configuration")
    for sub in ("incoming", "sets"):
        (root / sub).mkdir(mode=0o700, exist_ok=True)
    with (root / ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if request == "status":
            return {"sets": published(root)}
        if request == "space":
            return space(root)
        if m := re.fullmatch(rf"put ({SET}) ([a-z.-]+)", request):
            return put(root, m[1], m[2], stream)
        if m := re.fullmatch(rf"commit ({SET})", request):
            return commit(root, m[1], keep)
        kinds = "|".join(KINDS)
        if m := re.fullmatch(rf"bstatus ({kinds})", request):
            return {"bundles": bundles(root, m[1])}
        if m := re.fullmatch(rf"bput ({kinds}) ({NAME}) ({NAME})", request):
            if m[3] != BUNDLE and not m[3].endswith(".zst"):
                raise ValueError("unexpected file name")
            incoming = root / f"incoming-{m[1]}"
            incoming.mkdir(mode=0o700, exist_ok=True)
            return store(root, incoming, m[2], m[3], stream, m[3] == BUNDLE)
        if m := re.fullmatch(rf"bcommit ({kinds}) ({NAME})", request):
            return bundle_commit(root, m[1], m[2])
        if m := re.fullmatch(rf"bget ({kinds}) ({NAME}) ({NAME})", request):
            with (root / m[1] / m[2] / m[3]).open("rb") as f:
                shutil.copyfileobj(f, sys.stdout.buffer, CHUNK)
            sys.stdout.buffer.flush()
            return None
        raise ValueError("unsupported request")


if __name__ == "__main__":
    os.umask(0o077)
    try:
        reply = main(sys.argv[1:], os.environ.get("SSH_ORIGINAL_COMMAND", ""), sys.stdin.buffer)
        if reply is not None:
            print(json.dumps(reply))
    except (OSError, ValueError, KeyError, TypeError) as e:
        sys.exit(f"backup receiver refused: {e}")
