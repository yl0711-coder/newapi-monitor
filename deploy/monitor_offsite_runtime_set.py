#!/usr/bin/env python3
"""Stage or unpack Monitor's completed runtime set, independent of AWS credentials.

The existing offsite job must upload the exact list printed by 'stage' (plus
its unrelated business archives) before publishing its own completion marker.
This tool does not touch a live database, upload objects, or activate a restore.
"""
import argparse
import contextlib
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys

MEMBERS = {
    "main": ("monitor", "monitor-main.db.zst"),
    "facts": ("usage-facts", "monitor-facts.db.zst"),
    "token_meter": ("token-meter", "monitor-token-meter.db.zst"),
}
MANIFEST_LIMIT = 1 << 20
CHUNK = 1 << 20


@contextlib.contextmanager
def regular_file(path):
    # O_NONBLOCK avoids blocking on a FIFO before fstat rejects it.
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as f:
        if not stat.S_ISREG(os.fstat(f.fileno()).st_mode):
            raise ValueError(f"not a regular file: {path.name}")
        yield f


def read_set(path, staged=False):
    with regular_file(path) as f:
        raw = f.read(MANIFEST_LIMIT + 1)
    if not raw or len(raw) > MANIFEST_LIMIT:
        raise ValueError("invalid backup manifest size")
    manifest = json.loads(raw)
    version = manifest["version"]
    set_id = manifest["set_id"]
    if type(version) is not int or version not in (1, 2):
        raise ValueError("unsupported runtime backup format")
    if not isinstance(set_id, str) or not re.fullmatch(r"[0-9]{8}-[0-9]{6}\.[0-9]{9}", set_id):
        raise ValueError("invalid runtime set ID")
    want = "backup-set.json" if staged else f"backup-set-{set_id}.json"
    if path.name != want:
        raise ValueError("backup manifest name does not match its set ID")
    if version == 1 and manifest.get("token_meter") is not None:
        raise ValueError("V1 must not claim a Token meter member")
    result = []
    for role, (prefix, staged_name) in MEMBERS.items():
        if role == "token_meter" and version == 1:
            continue
        item = manifest.get(role)
        if not isinstance(item, dict):
            raise ValueError(f"required runtime member missing: {role}")
        raw_name = f"{prefix}-{set_id}.db"
        if item.get("file") != raw_name:
            raise ValueError(f"runtime member belongs to a different set: {role}")
        size, digest = item.get("bytes"), item.get("sha256")
        if type(size) is not int or size <= 0 or not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
            raise ValueError(f"invalid runtime member proof: {role}")
        result.append((role, raw_name, staged_name, size, digest))
    return manifest, raw, result


def copy_exact(source, destination, expected_size, expected_sha):
    n = 0
    h = hashlib.sha256()
    while data := source.read(CHUNK):
        n += len(data)
        if n > expected_size:
            raise ValueError("member exceeds manifest length")
        h.update(data)
        destination.write(data)
    if n != expected_size or h.hexdigest() != expected_sha:
        raise ValueError("runtime member length or SHA-256 does not match manifest")


def transform(source, output, size, sha, unpack):
    with regular_file(source) as src, output.open("xb") as dst:
        if not unpack and os.fstat(src.fileno()).st_size != size:
            raise ValueError("runtime member length does not match manifest")
        if unpack:
            with subprocess.Popen(["zstd", "-q", "-d", "-c"], stdin=src, stdout=subprocess.PIPE) as proc:
                try:
                    copy_exact(proc.stdout, dst, size, sha)
                except BaseException:
                    proc.kill()
                    raise
                if proc.wait() != 0:
                    raise ValueError("runtime member decompression failed")
        else:
            with subprocess.Popen(["zstd", "-q", "-T1", "-6", "-c"], stdin=subprocess.PIPE, stdout=dst) as proc:
                try:
                    copy_exact(src, proc.stdin, size, sha)
                finally:
                    proc.stdin.close()
                if proc.wait() != 0:
                    raise ValueError("runtime member compression failed")


def run(mode, input_path, output):
    unpack = mode == "unpack"
    manifest_path = input_path / "backup-set.json" if unpack else input_path
    manifest, raw, members = read_set(manifest_path, staged=unpack)
    # Never reuse an existing destination or leave a publishable partial set.
    output.mkdir(mode=0o700)
    complete = False
    try:
        outputs = []
        for role, raw_name, packed_name, size, sha in members:
            source, target = (packed_name, raw_name) if unpack else (raw_name, packed_name)
            try:
                transform(manifest_path.parent / source, output / target, size, sha, unpack)
            except (OSError, ValueError) as e:
                raise ValueError(f"{role}: {e}") from None
            outputs.append(target)
        final_manifest = f"backup-set-{manifest['set_id']}.json" if unpack else "backup-set.json"
        with (output / final_manifest).open("xb") as f:
            f.write(raw)
        complete = True
    finally:
        if not complete:
            shutil.rmtree(output)
    return {"set_id": manifest["set_id"], "version": manifest["version"],
            "manifest_sha256": hashlib.sha256(raw).hexdigest(),
            "files": [*outputs, final_manifest]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("stage", "unpack"))
    parser.add_argument("source", type=Path, help="published manifest (stage) or downloaded directory (unpack)")
    parser.add_argument("destination", type=Path, help="new private directory; must not exist")
    args = parser.parse_args()
    try:
        result = run(args.mode, args.source, args.destination)
    except (KeyError, TypeError, OSError, ValueError) as e:
        parser.exit(1, f"runtime set rejected: {e}\n")
    print(json.dumps(result, separators=(",", ":")))


if __name__ == "__main__":
    os.umask(0o077)
    sys.exit(main())
