#!/usr/bin/env python3
"""Keep a fixed number of Monitor backups in S3; remove older ones.

Runs on the short-term host with its own AWS identity (list and delete only).
The production host can upload but never delete.

  monitor_backup_s3_retention.py plan  --config FILE    show what would go
  monitor_backup_s3_retention.py apply --config FILE    remove it

Counted: one complete backup per day for the newest DAILY days, one per month
for the newest MONTHLY months, and the newest RELEASES release backups. Age
alone never removes anything, so a stopped job cannot empty the bucket. Every
other prefix (archives, hand-made cold copies) is reported and never touched.
"""
import argparse
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import subprocess

KEEP = {"daily": 14, "monthly": 6, "releases": 10}
ABANDONED = timedelta(days=7)   # an attempt without its completion record
SET = r"backup-set-[0-9]{8}-[0-9]{6}\.[0-9]{9}-[A-Za-z0-9_-]{8,48}"
SHAPES = {
    "daily": (rf"daily/([0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}})/(?:{SET}/)?", "MANIFEST.sha256"),
    "monthly": (rf"monthly/([0-9]{{4}}-[0-9]{{2}})/(?:{SET}/)?", "MANIFEST.sha256"),
    "releases": (r"releases/([A-Za-z0-9][A-Za-z0-9._-]{0,100})/[0-9a-f]{24}/", "bundle.json"),
}


def listing(aws, bucket, owner):
    out, token = [], None
    while True:
        body = json.loads(aws("s3api", "list-objects-v2", "--bucket", bucket, "--expected-bucket-owner", owner,
                              "--no-paginate", "--output", "json", *(("--continuation-token", token) if token else ())))
        out += body.get("Contents") or []
        if not body.get("IsTruncated"):
            return out
        token = body["NextContinuationToken"]


def plan(objects, now):
    """Return (keys to remove by prefix, kept prefixes by kind, untouched prefixes)."""
    groups = {}
    for o in objects:
        prefix = o["Key"][:o["Key"].rfind("/") + 1]
        groups.setdefault(prefix, []).append(o)
    kinds, other = {k: [] for k in SHAPES}, []
    for prefix, items in groups.items():
        for kind, (shape, marker) in SHAPES.items():
            if m := re.fullmatch(shape, prefix):
                last = max(datetime.fromisoformat(o["LastModified"].replace("Z", "+00:00")) for o in items)
                kinds[kind].append((prefix, m[1], last, any(o["Key"] == prefix + marker for o in items)))
                break
        else:
            other.append(prefix)
    remove, kept = {}, {}
    for kind, found in kinds.items():
        # Newest complete backup per day, month or release; then the newest N of these.
        best = {}
        for prefix, label, last, complete in found:
            if complete and (label not in best or last > best[label][1]):
                best[label] = (prefix, last)
        newest = sorted(best.values(), key=lambda b: b[1], reverse=True)[:KEEP[kind]]
        kept[kind] = [p for p, _ in newest]
        for prefix, _, last, complete in found:
            if prefix in kept[kind] or not newest:
                continue
            # A second copy of a kept day may still be in transfer or be wanted today.
            if now - last < (timedelta(days=2) if complete else ABANDONED):
                continue
            remove[prefix] = (SHAPES[kind][1], groups[prefix])
    return remove, kept, sorted(other)


def apply(aws, bucket, owner, remove):
    for prefix, (marker, items) in sorted(remove.items()):
        # The completion record goes first: an interrupted removal never looks like a usable backup.
        for key in sorted((o["Key"] for o in items), key=lambda k: k != prefix + marker):
            aws("s3api", "delete-object", "--bucket", bucket, "--key", key, "--expected-bucket-owner", owner)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("action", choices=("plan", "apply"))
    p.add_argument("--config", type=Path, required=True, help="JSON: aws, bucket, owner")
    a = p.parse_args()
    cfg = json.loads(a.config.read_text())

    def aws(*options):
        r = subprocess.run([cfg["aws"], "--no-cli-pager", *options], capture_output=True, text=True, timeout=120,
                           env={**os.environ, "AWS_PAGER": ""})
        if r.returncode:
            m = re.search(r"An error occurred \(([A-Za-z0-9_.-]+)\)", r.stderr)
            raise ValueError(f"AWS {options[1]} rejected the request: {m[1] if m else r.returncode}")
        return r.stdout

    try:
        remove, kept, other = plan(listing(aws, cfg["bucket"], cfg["owner"]), datetime.now(timezone.utc))
        print("keep:", {k: len(v) for k, v in kept.items()}, "| not managed:", len(other))
        for prefix, (_, items) in sorted(remove.items()):
            print("remove" if a.action == "apply" else "would remove", prefix, round(sum(o["Size"] for o in items) / 1e9, 2), "GB")
        if a.action == "apply":
            apply(aws, cfg["bucket"], cfg["owner"], remove)
    except (OSError, ValueError, KeyError, subprocess.SubprocessError) as e:
        p.exit(1, f"S3 retention failed: {e}\n")


if __name__ == "__main__":
    main()
