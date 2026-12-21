#!/usr/bin/env python3
"""Publish a staged Monitor set plus the existing business archives.

Use the host's existing AWS identity and a fresh attempt prefix. The caller must
already have staged the runtime members using monitor_offsite_runtime_set.py.
There are no deletes, ACL changes, policy changes, or fallback to a partial set.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

from monitor_offsite_runtime_set import CHUNK, read_set, regular_file

BUSINESS = ("evaluator-data.tar.zst", "monthly-statements.tar.zst")
MARKER = "MANIFEST.sha256"


def s3_listing(output, prefix):
    body = json.loads(output)
    if body.get("NextToken") or body.get("IsTruncated"):
        raise ValueError("offsite attempt prefix has more objects than expected")
    sizes = {}
    for item in body.get("Contents", []):
        key, size = item["Key"], item["Size"]
        name = key.removeprefix(prefix)
        if not key.startswith(prefix) or not name or "/" in name or name in sizes or type(size) is not int or size < 0:
            raise ValueError("unexpected or duplicate item in remote exact-prefix listing")
        sizes[name] = size
    return sizes


def fingerprint(path):
    with regular_file(path) as f:
        before = os.fstat(f.fileno())
        digest = hashlib.sha256()
        for data in iter(lambda: f.read(CHUNK), b""):
            digest.update(data)
        after = os.fstat(f.fileno())
        if before.st_size <= 0 or file_identity(before) != file_identity(after):
            raise ValueError(f"source changed or empty: {path.name}")
        return before.st_size, digest.hexdigest(), file_identity(before)


def file_identity(info):
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def publish(staged, archives, prefix, aws):
    manifest_path = staged / "backup-set.json"
    manifest, _, members = read_set(manifest_path, staged=True)
    end = re.escape(f"backup-set-{manifest['set_id']}") + r"-[A-Za-z0-9_-]{8,48}/"
    if (not re.fullmatch(r"s3://[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]/(?:[A-Za-z0-9_=.\-/]+/)?" + end, prefix)
            or any(part in ("", ".", "..") for part in prefix[5:-1].split("/"))):
        raise ValueError("destination must be a private, new, exact attempt prefix for this set")
    paths = [*(staged / packed for _, _, packed, _, _ in members), manifest_path,
             *(archives / basename for basename in BUSINESS)]
    proof = {path.name: fingerprint(path) for path in paths}
    bucket, key_prefix = prefix[5:].split("/", 1)

    def listing():
        return s3_listing(aws("s3api", "list-objects-v2", "--bucket", bucket, "--prefix", key_prefix,
                              "--no-paginate", "--max-keys", "16", "--output", "json"), key_prefix)

    expected = {name: size for name, (size, _, _) in proof.items()}
    if listing():
        raise ValueError("destination prefix already in use; no objects uploaded")

    def upload(path):
        aws("s3", "cp", str(path), prefix + path.name, "--only-show-errors", "--no-follow-symlinks",
            "--checksum-algorithm", "SHA256")

    with tempfile.TemporaryDirectory(prefix="monitor-offsite-proof-") as temp:
        marker = Path(temp) / MARKER
        marker.write_text("".join(f"{sha}  {name}\n" for name, (_, sha, _) in proof.items()), encoding="ascii")
        for path in paths:
            identity = proof[path.name][2]
            if file_identity(path.lstat()) != identity:
                raise ValueError(f"source changed before upload: {path.name}")
            upload(path)
            if file_identity(path.lstat()) != identity:
                raise ValueError(f"source changed during upload: {path.name}")
        if listing() != expected:
            raise ValueError("remote set missing a required object or object size mismatch; marker withheld")
        upload(marker)
        if listing() != {**expected, MARKER: marker.stat().st_size}:
            raise ValueError("remote completion evidence missing or not the expected set")
    return len(paths)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runtime_stage", type=Path)
    parser.add_argument("business_stage", type=Path)
    parser.add_argument("destination", help="fresh exact S3 attempt prefix; see operator notes")
    parser.add_argument("--profile")
    parser.add_argument("--region")
    args = parser.parse_args()
    command = ["aws"]
    if args.profile:
        command += ["--profile", args.profile]
    if args.region:
        command += ["--region", args.region]

    def aws(*options):
        return subprocess.run([*command, *options], check=True, text=True, stdout=subprocess.PIPE,
                              env={**os.environ, "AWS_PAGER": ""}).stdout

    try:
        count = publish(args.runtime_stage, args.business_stage, args.destination, aws)
    except (KeyError, TypeError, OSError, ValueError, subprocess.CalledProcessError) as e:
        parser.exit(1, f"offsite publication failed: {e}\n")
    print(f"Verified {count} required uploads; completion marker published last")


if __name__ == "__main__":
    os.umask(0o077)
    sys.exit(main())
