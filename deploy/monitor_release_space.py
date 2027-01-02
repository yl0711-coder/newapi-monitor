#!/usr/bin/env python3
"""Before a release: is there room on both hosts? Afterwards: which images are old?

  monitor_release_space.py check --config FILE [--urgent]
        exit 1 unless this host can take the release's backups plus the next
        daily backup, the short-term host can receive them, and the backup of
        the previous release has been delivered. --urgent, for an emergency fix
        the owner has approved, waives only the last condition.
  monitor_release_space.py images [--releases DIR]
        list Monitor images that are neither used by a container nor the
        version before the current one. It never removes anything.
"""
import argparse
import json
import os
from pathlib import Path
import subprocess

import monitor_backup_bundle as bundle

LIMIT_PERCENT = 70   # Monitor refuses a backup beyond this (MONITOR_STORAGE_LIMIT_PERCENT)
IMAGE = "ghcr.io/yl0711-coder/newapi-monitor"


def docker(*args):
    return subprocess.run(["docker", *args], check=True, capture_output=True, text=True, timeout=60).stdout


def live_bytes(data):
    """Everything in Monitor's data directory; each backup copies at most this."""
    return sum(p.stat().st_size for p in data.rglob("*") if p.is_file() and not p.is_symlink())


def problems(root, live, disk, receiver, urgent=False):
    """`disk`: (used, available) bytes. `receiver`: reply to "space"."""
    found = []
    used, free = disk
    # The release leaves one full copy (cold backup and snapshot), the daily backup another.
    after = 100 * (used + 2 * live) / (used + free)
    if after > LIMIT_PERCENT:
        found.append(f"this host would reach {after:.0f}% with the release and the next daily backup, limit {LIMIT_PERCENT}%")
    if receiver["room"] < receiver["need"]:
        found.append(f"the short-term host has room for {receiver['room'] / 1e9:.1f} GB, needs {receiver['need'] / 1e9:.1f} GB")
    late = [r[1].name for r in bundle.undelivered(root)]
    if late and not urgent:
        found.append("release backup not delivered yet: " + ", ".join(late))
    return found


def old_images(images, used, previous):
    """`images`: [(id, digest, created)], newest first. Unknown previous version: keep the newest two."""
    keep = set(used) | {i for i, digest, _ in images if previous and digest == previous}
    if not previous or not any(digest == previous for _, digest, _ in images):
        keep |= {i for i, _, _ in images[:2]}
    return [row for row in images if row[0] not in keep]


def check(config, urgent):
    cfg = json.loads(config.read_text())
    mounts = {m["Destination"]: m["Source"] for m in json.loads(docker("inspect", "nexusapi-monitor"))[0]["Mounts"]}
    s = os.statvfs(mounts["/backup"])
    disk = ((s.f_blocks - s.f_bfree) * s.f_frsize, s.f_bavail * s.f_frsize)
    receiver = bundle.request(cfg["ssh"], "space", stdin=subprocess.DEVNULL)
    return problems(Path(cfg["releases"]), live_bytes(Path(mounts["/data"])), disk, receiver, urgent)


def images(root):
    rows = []
    for line in docker("images", "--no-trunc", "--digests", "--format", "{{json .}}", IMAGE).splitlines():
        r = json.loads(line)
        rows.append((r["ID"], r["Digest"], r["CreatedAt"]))
    rows = sorted(set(rows), key=lambda r: r[2], reverse=True)
    containers = docker("ps", "-aq", "--no-trunc").split()
    used = docker("inspect", "-f", "{{.Image}}", *containers).split() if containers else []
    done = bundle.releases(root) if root else []
    previous = json.loads((done[-1][1] / "baseline.json").read_text())["old"].split("@")[-1] if done else None
    return old_images(rows, used, previous)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest="action", required=True)
    c = sub.add_parser("check")
    c.add_argument("--config", type=Path, required=True)
    c.add_argument("--urgent", action="store_true")
    sub.add_parser("images").add_argument("--releases", type=Path)
    a = p.parse_args()
    try:
        if a.action == "images":
            for row in images(a.releases):
                print(*row)
            return
        found = check(a.config, a.urgent)
    except bundle.ERRORS as e:
        p.exit(1, f"space check failed: {e}\n")
    if found:
        p.exit(1, "do not release:\n" + "".join(f"  - {f}\n" for f in found))
    print("room on both hosts")


if __name__ == "__main__":
    main()
