#!/usr/bin/env python3
"""Receive short-term Monitor backup sets. Installed as an SSH forced command.

usage: monitor_backup_receive.py ROOT [KEEP]   (request in SSH_ORIGINAL_COMMAND)
  put SET FILE   store one stream in the private incoming directory
  commit SET     verify every member against the manifest, publish, keep newest KEEP
  status         list published sets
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
CHUNK = 1 << 20


def guard(root):
    s = os.statvfs(root)
    if s.f_bavail <= (s.f_blocks + 4) // 5:
        raise ValueError("receiver disk would exceed the 80% watermark")


def sync_dir(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def put(root, set_id, name, stream):
    if name not in (MANIFEST, *MEMBERS.values()):
        raise ValueError("unexpected file name")
    incoming = root / "incoming"
    # One sender: anything left from another interrupted set is not a backup.
    for other in incoming.iterdir():
        if other.name != set_id:
            shutil.rmtree(other)
    (incoming / set_id).mkdir(mode=0o700, exist_ok=True)
    part = incoming / set_id / (name + ".part")
    part.unlink(missing_ok=True)
    limit = 1 << 20 if name == MANIFEST else None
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


def verify(directory, set_id):
    raw = (directory / MANIFEST).read_bytes()
    manifest = json.loads(raw)
    if manifest["set_id"] != set_id or manifest["version"] != 2:
        raise ValueError("manifest does not describe this set")
    if {p.name for p in directory.iterdir()} != {MANIFEST, *MEMBERS.values()}:
        raise ValueError("incomplete or unexpected set contents")
    for role, name in MEMBERS.items():
        want, size, digest = manifest[role], 0, hashlib.sha256()
        with subprocess.Popen(["zstd", "-q", "-d", "-c", str(directory / name)], stdout=subprocess.PIPE) as p:
            while data := p.stdout.read(CHUNK):
                size += len(data)
                digest.update(data)
            if p.wait() != 0:
                raise ValueError(f"{role}: decompression failed")
        if size != want["bytes"] or digest.hexdigest() != want["sha256"]:
            raise ValueError(f"{role}: length or SHA-256 does not match the manifest")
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
        if m := re.fullmatch(rf"put ({SET}) ([a-z.-]+)", request):
            return put(root, m[1], m[2], stream)
        if m := re.fullmatch(rf"commit ({SET})", request):
            return commit(root, m[1], keep)
        raise ValueError("unsupported request")


if __name__ == "__main__":
    os.umask(0o077)
    try:
        print(json.dumps(main(sys.argv[1:], os.environ.get("SSH_ORIGINAL_COMMAND", ""), sys.stdin.buffer)))
    except (OSError, ValueError, KeyError, TypeError) as e:
        sys.exit(f"backup receiver refused: {e}")
