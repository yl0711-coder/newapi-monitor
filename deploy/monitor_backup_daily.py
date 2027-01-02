#!/usr/bin/env python3
"""Daily Monitor backup delivery: short-term copy on another host, long-term copy in S3.

1. Wait for today's application-published backup set.
2. Stream it compressed to the short-term host, which verifies every member.
3. Only then remove older local sets.
4. Stage and publish the same set to S3 with the existing publisher.
5. When both copies verified, remove the delivered local set as well.
The agent data (its own small store) travels with every set to both targets.
Steps 2 and 4 are independent: a failure of one never skips the other, but the
run is reported failed. Local sets are never removed without a verified copy.
"""
import argparse
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time

import monitor_backup_bundle as bundle

CHUNK = 1 << 20
AGENTS = "referral.tar.zst"
SET = r"[0-9]{8}-[0-9]{6}\.[0-9]{9}"
ERRORS = (OSError, ValueError, TypeError, KeyError, subprocess.SubprocessError, sqlite3.Error)


class Interrupted(BaseException):
    """SIGTERM: stop the whole run, never continue with the next step."""


def set_time(set_id):
    return datetime.strptime(set_id.split(".")[0], "%Y%m%d-%H%M%S").replace(tzinfo=timezone.utc)


def newest_manifest(root):
    names = sorted(p.name for p in root.glob("backup-set-*.json")
                   if re.fullmatch(rf"backup-set-{SET}\.json", p.name))
    return root / names[-1] if names else None


def wait_for_today(find_root, deadline, slot="00:00", *, finished=lambda path: True, now=lambda: datetime.now(timezone.utc), sleep=time.sleep):
    # A catch-up backup made before today's fixed slot is not today's backup.
    hour, minute = map(int, slot.split(":"))
    earliest = now().replace(hour=hour, minute=minute, second=0, microsecond=0)
    while True:
        try:
            path = newest_manifest(find_root())
        except ERRORS as e:  # e.g. Monitor restarting; the deadline still applies
            print(f"waiting: {e}", flush=True)
            path = None
        if path and set_time(path.name[11:-5]) >= earliest and finished(path):
            return
        if now() >= deadline:
            raise ValueError("no completed Monitor backup for today")
        sleep(60)


def clear_older(cfg, modules, resolve, aws, state, now, finished):
    """Deliver a set left from before today's slot, e.g. the catch-up after a release.

    Left here, it can fill the disk so far that Monitor refuses today's backup,
    and this job would wait for that backup in vain. Its outcome sets no
    receipt: only today's set decides whether the daily backup succeeded.
    """
    root = resolve()
    path = newest_manifest(root)
    hour, minute = map(int, cfg.get("slot", "00:00").split(":"))
    if (not path or set_time(path.name[11:-5]) >= now().replace(hour=hour, minute=minute, second=0, microsecond=0)
            or any(p.name.endswith(".tmp") for p in root.iterdir()) or not finished(path)):
        return
    print("delivering an older set first to make room", flush=True)
    failures = []
    with modules[0].exclusive(state):
        deliver(cfg, modules, resolve, aws, state, now, failures, lambda name, ok: None, finished)
    if failures:
        raise ValueError("; ".join(failures))


# Monitor publishes the manifest, re-reads the whole set, and deletes it again if
# that last check fails. Only these messages mean the set is there to stay.
FINISHED = ("Monitor 双库成套在线备份完成", "Monitor 双库备份已完成", "现有成套备份已验证")


def monitor_finished(path, logs):
    published = path.stat().st_mtime
    for line in logs(int(published)).splitlines():
        m = re.search(r'time="?([0-9T:.+-]+Z?)', line)
        if m and any(text in line for text in FINISHED) and datetime.fromisoformat(m[1]).timestamp() >= published:
            return True
    return False


def send_file(command, source, size, sha):
    """Compress one member into ssh; hash the bytes actually read."""
    digest, sent = hashlib.sha256(), 0
    with source.open("rb") as f, tempfile.TemporaryFile() as err:
        z = subprocess.Popen(["zstd", "-q", "-T1", "-6", "-c"], stdin=subprocess.PIPE, stdout=subprocess.PIPE)
        remote = subprocess.Popen(command, stdin=z.stdout, stdout=subprocess.PIPE, stderr=err)
        z.stdout.close()
        try:
            while data := f.read(CHUNK):
                digest.update(data)
                sent += len(data)
                z.stdin.write(data)
            z.stdin.close()
            # A compressor failure looks like a normal end of input to the receiver;
            # its own hash check on commit rejects such a member.
            if z.wait(timeout=60) != 0:
                raise ValueError("compression failed")
            out = remote.communicate(timeout=900)[0]
        except BaseException as e:
            for p in (z, remote):
                p.kill()
                p.wait()
            if isinstance(e, BrokenPipeError):
                err.seek(0)
                raise ValueError("receiver stopped: " + err.read(300).decode(errors="replace").strip()) from None
            raise
        if remote.returncode:
            err.seek(0)
            raise ValueError("receiver: " + err.read(300).decode(errors="replace").strip())
    if sent != size or digest.hexdigest() != sha:
        raise ValueError(f"local member does not match its manifest: {source.name}")
    return json.loads(out)


def ship(ssh, path, raw, manifest, members):
    set_id = manifest["set_id"]

    def call(request, **kw):
        p = subprocess.run([*ssh, request], capture_output=True, timeout=1800, **kw)
        if p.returncode:
            raise ValueError("receiver: " + p.stderr.decode(errors="replace").strip()[:300])
        return json.loads(p.stdout)

    if set_id not in call("status", stdin=subprocess.DEVNULL)["sets"]:
        for _, name, packed, size, sha in members:
            send_file([*ssh, f"put {set_id} {packed}"], path.parent / name, size, sha)
        call(f"put {set_id} backup-set.json", input=raw)
    result = call(f"commit {set_id}", stdin=subprocess.DEVNULL)
    if result["verified"] != set_id or result["manifest_sha256"] != hashlib.sha256(raw).hexdigest():
        raise ValueError("receiver did not verify this exact set")
    return result["sets"]


def prune_local(root, newest, read_set, include_newest=False):
    """Remove complete sets older than `newest` (and itself on request), manifest first, exact names only."""
    if any(p.name.endswith(".tmp") for p in root.iterdir()):
        raise ValueError("a backup is being written; local cleanup postponed")
    removed = []
    for path in sorted(root.glob("backup-set-*.json")):
        if not re.fullmatch(rf"backup-set-{SET}\.json", path.name) or path.name > newest.name or (
                path == newest and not include_newest):
            continue
        manifest, _, members = read_set(path)
        files = [root / m[1] for m in members]
        for f, m in zip(files, members):
            info = f.lstat()
            if f.is_symlink() or info.st_nlink != 1 or info.st_size != m[3]:
                raise ValueError(f"unexpected backup member, nothing removed: {f.name}")
        path.unlink()
        for f in files:
            f.unlink()
        removed.append(manifest["set_id"])
    return removed


def ship_agents(modules, ssh, source, set_id, state):
    """A consistent copy of the agent store, verified again by the receiver."""
    host, _, _, arch = modules
    with tempfile.TemporaryDirectory(dir=state, prefix="offsite-run-") as temp:
        work = Path(temp)
        arch.archive(source, work / AGENTS, work, lambda: host.guard_space(state))
        raw = work / AGENTS.removesuffix(".zst")
        with raw.open("xb") as out:
            subprocess.run(["zstd", "-q", "-d", "-c", str(work / AGENTS)], stdout=out, check=True)
        (work / "send").mkdir()
        # The store is live: a retry carries newer content and needs its own name.
        name = f"{set_id}-{datetime.now(timezone.utc):%Y%m%dT%H%M%S}-{secrets.token_hex(4)}"
        bundle.deliver("referral", name, [(raw.name, raw, *bundle.digest(raw))], work / "send",
                       lambda: host.guard_space(state), ssh=ssh)


def to_s3(modules, path, manifest_sha, manifest, business, state, bucket, owner, aws):
    host, publisher, runtime, arch = modules
    publisher.BUSINESS = tuple(name for name, _ in business)
    when = set_time(manifest["set_id"])
    planned = host.destinations(bucket, when, manifest, secrets.token_hex(12))
    for prefix in planned:
        if publisher.list_prefix(aws, prefix, owner):
            raise ValueError("offsite target prefix already in use")
    with tempfile.TemporaryDirectory(dir=state, prefix="offsite-run-") as temp:
        work = Path(temp)
        staged, archives = work / "runtime", work / "business"
        original = runtime.copy_exact

        def guarded(source, destination, size, sha):
            class Guarded:
                count = 0

                def write(self, data):
                    self.count += 1
                    if self.count % 64 == 1:
                        host.guard_space(state, 256 << 20)
                    destination.write(data)
            return original(source, Guarded(), size, sha)

        # The compressed size is unknown beforehand. Check the real free space
        # while writing instead of demanding room for the uncompressed set.
        runtime.copy_exact = guarded
        try:
            packed = runtime.run("stage", path, staged)
        finally:
            runtime.copy_exact = original
        if packed["manifest_sha256"] != manifest_sha:
            raise ValueError("runtime manifest changed after selection")
        archives.mkdir(mode=0o700)
        for name, source in business:
            arch.archive(source, archives / name, work, lambda: host.guard_space(state))
        for prefix in planned:
            publisher.publish(staged, archives, prefix, aws, expected_owner=owner)
            print(f"verified offsite prefix: {prefix}", flush=True)


def receipts(host, state, name, ok):
    host.receipt(state, f"{name}.ok" if ok else f"{name}.failed")
    if ok:
        (state / f"{name}.failed").unlink(missing_ok=True)


def run(cfg, modules, resolve, aws, *, wait_seconds, finished=lambda path: True, now=lambda: datetime.now(timezone.utc)):
    host, _, runtime, _ = modules
    state = host.verified_state(Path(cfg["state"]))
    if wait_seconds:
        try:
            try:
                clear_older(cfg, modules, resolve, aws, state, now, finished)
            except ERRORS as e:
                print(f"older set not cleared: {e}", flush=True)
            wait_for_today(resolve, now() + timedelta(seconds=wait_seconds), cfg.get("slot", "00:00"),
                           finished=finished, now=now)
        except (*ERRORS, Interrupted):
            for name in ("offsite", "shortterm"):
                receipts(host, state, name, False)
            raise
    failures, pending = [], {"offsite", "shortterm"}

    def done(name, ok):
        pending.discard(name)
        receipts(host, state, name, ok)

    with host.exclusive(state):
        try:
            deliver(cfg, modules, resolve, aws, state, now, failures, done, finished)
        except BaseException:
            for name in pending:
                receipts(host, state, name, False)
            raise
    if failures:
        raise ValueError("; ".join(failures))


def deliver(cfg, modules, resolve, aws, state, now, failures, done, finished):
    host, _, runtime, _ = modules
    root = resolve()
    path, manifest, sha, size = host.latest_set(root, 2, now())
    if not finished(path):
        raise ValueError("the newest backup set is still being verified by Monitor")
    manifest, raw, members = runtime.read_set(path)
    if hashlib.sha256(raw).hexdigest() != sha:
        raise ValueError("runtime manifest changed after selection")
    print(f"backup set {manifest['set_id']} bytes={size}", flush=True)
    try:
        kept = ship(cfg["ssh"], path, raw, manifest, members)
        print("short-term copy verified; remote sets:", *kept, flush=True)
        ship_agents(modules, cfg["ssh"], Path(cfg["referral"]).resolve(strict=True), manifest["set_id"], state)
        print("short-term agent data verified", flush=True)
        done("shortterm", True)
    except ERRORS as e:
        failures.append(f"short-term: {e}")
        done("shortterm", False)
    else:
        try:
            print("removed older local sets:", *(prune_local(root, path, runtime.read_set) or ["none"]), flush=True)
        except ERRORS as e:
            failures.append(f"local cleanup: {e}")
    try:
        business = [("monthly-statements.tar.zst", Path(cfg["monthly"]).resolve(strict=True)),
                    (AGENTS, Path(cfg["referral"]).resolve(strict=True))]
        to_s3(modules, path, sha, manifest, business, state, cfg["bucket"], cfg["owner"], aws)
        done("offsite", True)
    except ERRORS as e:
        failures.append(f"S3: {e}")
        done("offsite", False)
    if not failures:
        # Both copies were verified in this run, so this host need not keep one.
        try:
            print("removed delivered local sets:", *(prune_local(root, path, runtime.read_set, True) or ["none"]), flush=True)
        except ERRORS as e:
            failures.append(f"local cleanup: {e}")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--config", type=Path, required=True, help="JSON: modules, state, monthly, referral, bucket, owner, aws, ssh, slot")
    p.add_argument("--wait-seconds", type=int, default=0, help="wait for today's set; 0 uses the newest set now")
    args = p.parse_args()
    os.umask(0o077)

    def stop(signum, _):
        raise Interrupted(f"interrupted by signal {signum}")
    signal.signal(signal.SIGTERM, stop)
    cfg = json.loads(args.config.read_text())
    sys.path.insert(0, cfg["modules"])
    import monitor_offsite_archive as arch
    import monitor_offsite_host as host
    import monitor_offsite_publish as publisher
    import monitor_offsite_runtime_set as runtime

    def resolve():
        if "backup" in cfg:
            return Path(cfg["backup"]).resolve(strict=True)
        import monitor_release_routes as routes
        backup, version = routes.check(host.release_journal(Path(cfg["state"])), *routes.inspect("nexusapi-monitor"))
        if version != 2:
            raise ValueError("unexpected Monitor backup format")
        return backup

    def aws(*options):
        r = subprocess.run([cfg["aws"], "--no-cli-pager", "--cli-connect-timeout", "8", *options],
                           capture_output=True, text=True, timeout=900,
                           env={**os.environ, "AWS_PAGER": "", "AWS_MAX_ATTEMPTS": "2"})
        if r.returncode:
            m = re.search(r"An error occurred \(([A-Za-z0-9_.-]+)\)", r.stderr)
            raise ValueError(f"AWS {options[1]} rejected the request: {m[1] if m else r.returncode}")
        return r.stdout

    def logs(since):
        return subprocess.run(["docker", "logs", "--since", str(since), "nexusapi-monitor"], check=True, timeout=60,
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT).stdout.decode(errors="replace")

    def finished(path):
        return "backup" in cfg or monitor_finished(path, logs)

    try:
        run(cfg, (host, publisher, runtime, arch), resolve, aws, wait_seconds=args.wait_seconds, finished=finished)
    except (*ERRORS, Interrupted) as e:
        p.exit(1, f"backup delivery failed: {e}\n")
    print("backup delivery complete")


if __name__ == "__main__":
    main()
