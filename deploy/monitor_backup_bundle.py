#!/usr/bin/env python3
"""Move Monitor release backups off the production host.

Each finished release leaves a cold backup and a pre-migration snapshot. This
job compresses them, stores them on the short-term host and in S3, and has both
verified. Nothing local is ever removed before that is recorded.

A release directory holds the data from BEFORE its switch, i.e. the state the
previous version left. Three rules decide what this host still keeps:
  - A release that ran healthy and without a restart for OBSERVE_SECONDS is
    stable. Then no release backup stays here.
  - Until then one backup stays: the one taken when the last stable version was
    left. With 8 -> 11 -> 12 and 11 never stable, that is the backup in the
    directory of 11. The others go as soon as both copies are verified.
  - A disk at PRESSURE_PERCENT overrides both: every delivered backup goes, the
    way back only while the short-term host confirms that it still has it.
Monitor's own current snapshot goes only once its release is stable, whatever the
disk, and while the running image is labelled to start without it; its manifest and a record stay. An older
image needs the files back first (docs/monitor-operations.md).
A snapshot of a release that never finished belongs to no release directory. It
goes once a later release is stable and delivered.
An empty file KEEP-BACKUPS in the releases directory prolongs the observation.

  monitor_backup_bundle.py run --config FILE      one pass (from a timer)
  monitor_backup_bundle.py list --config FILE     release backups on the short-term host
  monitor_backup_bundle.py fetch NAME OUTPUT --config FILE
                                                  bring one back, verify and unpack it
  monitor_backup_bundle.py unpack BUNDLE OUTPUT   verify and restore a bundle
"""
import argparse
import base64
import contextlib
from datetime import datetime, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import signal
import sqlite3
import stat
import subprocess
import sys
import tempfile
import time

CHUNK = 1 << 20
MANIFEST = "bundle.json"
NAME = r"[A-Za-z0-9][A-Za-z0-9._-]{0,100}"
SNAPSHOT = r"pre-migrate-[0-9]{8}-[0-9]{6}\.[0-9]{9}"
RECORD = "offloaded.json"
STABLE_SECONDS = 1800          # before the first delivery of a new release
OBSERVE_SECONDS = 6 * 3600
OVERDUE_SECONDS = 3 * 3600     # an undelivered release is a failure from here on
STALLED_SECONDS = 9 * 3600     # the same, while the daily backup has the way
PRESSURE_PERCENT = 70
HOLD = "KEEP-BACKUPS"
HOT_TRIES = 3
OFFLOADED = "OFFLOADED"         # read by monitor/store_migration_offload.go
LABEL = "newapi-monitor.snapshot-offload"
ERRORS = (OSError, ValueError, TypeError, KeyError, subprocess.SubprocessError, sqlite3.Error)


class Interrupted(BaseException):
    """SIGTERM: stop at once; nothing is removed without a finished record."""


def digest(path):
    h, size = hashlib.sha256(), 0
    with path.open("rb") as f:
        while data := f.read(CHUNK):
            h.update(data)
            size += len(data)
    return size, h.hexdigest()


def plain(path):
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or path.resolve() != path:
        raise ValueError(f"not a plain file: {path.name}")
    return info


def pack(source, target, size, sha, guard):
    """Compress `source` and prove that exactly the recorded bytes were read."""
    plain(source)
    h, count = hashlib.sha256(), 0
    with source.open("rb") as f, target.open("xb") as out:
        with subprocess.Popen(["zstd", "-q", "-T1", "-3", "-c"], stdin=subprocess.PIPE, stdout=out) as z:
            try:
                while data := f.read(CHUNK):
                    if count % (64 * CHUNK) == 0:
                        guard()
                    h.update(data)
                    count += len(data)
                    z.stdin.write(data)
            except BaseException:
                z.kill()
                raise
            finally:
                with contextlib.suppress(BrokenPipeError):
                    z.stdin.close()
        if z.returncode:
            raise ValueError(f"compression failed: {source.name}")
    if (count, h.hexdigest()) != (size, sha):
        raise ValueError(f"local file does not match its manifest: {source.name}")


def request(ssh, text, **kw):
    r = subprocess.run([*ssh, text], capture_output=True, timeout=1800, **kw)
    if r.returncode:
        raise ValueError("receiver: " + r.stderr.decode(errors="replace").strip()[:300])
    return json.loads(r.stdout)


def deliver(kind, name, sources, work, guard, *, ssh=None, s3=None):
    """Send one bundle. sources: (file name, path, size, sha256) of the raw data.

    Every compressed member is staged once, sent to each target and dropped, so
    the workspace never holds more than one member. Returns the manifest hash.
    """
    if not re.fullmatch(NAME, name) or len({s[0] for s in sources}) != len(sources) or not sources:
        raise ValueError("invalid bundle")
    manifest = json.dumps({"format": 1, "kind": kind, "name": name, "members": {
        file: {"bytes": size, "sha256": sha} for file, _, size, sha in sources}}, sort_keys=True).encode()
    want = hashlib.sha256(manifest).hexdigest()
    have = ssh and name in request(ssh, f"bstatus {kind}", stdin=subprocess.DEVNULL)["bundles"]
    for file, path, size, sha in sources:
        packed = work / (file + ".zst")
        try:
            pack(path, packed, size, sha, guard)
            if ssh and not have:
                with packed.open("rb") as f:
                    request(ssh, f"bput {kind} {name} {packed.name}", stdin=f)
            if s3:
                s3.put(packed)
        finally:
            packed.unlink(missing_ok=True)
    if ssh:
        if not have:
            request(ssh, f"bput {kind} {name} {MANIFEST}", input=manifest)
        got = request(ssh, f"bcommit {kind} {name}", stdin=subprocess.DEVNULL)
        if got["verified"] != name or got["manifest_sha256"] != want:
            raise ValueError("receiver did not verify this exact bundle")
    if s3:
        path = work / MANIFEST
        path.write_bytes(manifest)
        try:
            s3.finish(path)
        finally:
            path.unlink()
    return want


class Bucket:
    """One new S3 prefix. S3 confirms every SHA-256; bundle.json arrives last."""

    def __init__(self, aws, bucket, owner, prefix):
        self.aws, self.bucket, self.owner, self.prefix, self.sizes = aws, bucket, owner, prefix, {}
        if self.listing():
            raise ValueError("offsite target prefix already in use")

    def listing(self):
        body = json.loads(self.aws("s3api", "list-objects-v2", "--bucket", self.bucket, "--prefix", self.prefix,
                                   "--expected-bucket-owner", self.owner, "--no-paginate", "--max-keys", "64", "--output", "json"))
        if body.get("IsTruncated"):
            raise ValueError("unexpected objects in the offsite prefix")
        return {o["Key"].removeprefix(self.prefix): o["Size"] for o in body.get("Contents") or []}

    def put(self, path):
        size, sha = digest(path)
        if size > 5_000_000_000:
            raise ValueError("member exceeds the single upload limit")
        check = base64.b64encode(bytes.fromhex(sha)).decode()
        got = json.loads(self.aws("s3api", "put-object", "--bucket", self.bucket, "--key", self.prefix + path.name,
                                  "--body", str(path), "--expected-bucket-owner", self.owner, "--if-none-match", "*",
                                  "--checksum-algorithm", "SHA256", "--checksum-sha256", check, "--output", "json"))
        if got.get("ChecksumSHA256") != check:
            raise ValueError(f"S3 did not confirm the expected SHA-256: {path.name}")
        self.sizes[path.name] = size

    def finish(self, manifest):
        if self.listing() != self.sizes:
            raise ValueError("remote bundle is incomplete; manifest withheld")
        self.put(manifest)
        if self.listing() != self.sizes:
            raise ValueError("remote bundle is incomplete")


def releases(root):
    """Finished releases that still hold a local cold backup, oldest first."""
    found = []
    for d in root.iterdir():
        if d.is_symlink() or not (d / "switched.json").is_file() or not (d / "cold-backup/manifest.json").is_file():
            continue
        done = json.loads((d / "switched.json").read_text())
        members = json.loads((d / "cold-backup/manifest.json").read_text())
        # Only the current layout; older hand-made records are left alone.
        if set(done) >= {"at", "pin"} and re.fullmatch(SNAPSHOT, done["pin"]) and "data/token-meter.db" in members:
            found.append((float(done["at"]), d, done["pin"], members))
    return sorted(found, key=lambda r: r[0])


def cold_files(d, members):
    out = []
    for relative, m in sorted(members.items()):
        path = d / "cold-backup" / relative
        if Path(relative).is_absolute() or ".." in Path(relative).parts or not re.fullmatch(r"[A-Za-z0-9._/-]+", relative):
            raise ValueError("unexpected cold backup member")
        out.append((relative.replace("/", "__"), path, m["bytes"], m["sha256"]))
    return out


def snapshot_files(backup, pin):
    base = backup / pin
    raw = (base / "manifest.json").read_bytes()
    if (base / "READY").read_text().strip() != "sha256:" + hashlib.sha256(raw).hexdigest():
        raise ValueError("snapshot is not complete")
    proof = json.loads((backup / f".pre-migrate-verification-{pin}.json").read_text())
    if proof["snapshot_dir"] != pin or proof["status"] != "passed":
        raise ValueError("snapshot verification did not pass")
    out = [("snapshot__" + s["snapshot_file"], base / s["snapshot_file"], s["size_bytes"], s["file_sha256"])
           for s in json.loads(raw)["stores"]]
    if {f[0] for f in out} != {"snapshot__monitor.db", "snapshot__usage-facts.db"}:
        raise ValueError("unexpected snapshot members")
    size, sha = digest(base / "manifest.json")
    return [*out, ("snapshot__manifest.json", base / "manifest.json", size, sha)]


def opened(paths):
    want = {(p.stat().st_dev, p.stat().st_ino) for p in paths}
    for fd in Path("/proc").glob("[0-9]*/fd/*"):
        try:
            s = fd.stat()
        except (FileNotFoundError, ProcessLookupError):
            continue
        if (s.st_dev, s.st_ino) in want:
            return True
    return False


def write_record(path, value, owner=None):
    fd, temp = tempfile.mkstemp(dir=path.parent, prefix=".offload-")
    with os.fdopen(fd, "w") as f:
        json.dump(value, f)
        f.flush()
        if owner:
            os.fchown(f.fileno(), owner.st_uid, owner.st_gid)
        os.fsync(f.fileno())
    os.replace(temp, path)


def retire(d, pin, members, backup, is_open=opened, sheds=False):
    """Remove one release's local copies: exact recorded files only.

    Returns whether everything is gone. Monitor's current snapshot stays unless
    the running image starts without it (`sheds`); then its manifest, READY and
    a record remain, so that image still recognises its own migration.
    """
    pins = [json.loads(p.read_text())["snapshot_dir"] for p in backup.glob(".pre-migration-plan-*.json")]
    if len(pins) != 1:
        raise ValueError("Monitor's current snapshot is not clear, nothing removed")
    files = [(p, size) for _, p, size, _ in cold_files(d, members) if os.path.lexists(p)]
    snapshot, current = backup / pin, pins[0] == pin
    data, control = {"monitor.db", "usage-facts.db"}, {"READY", "manifest.json", OFFLOADED}
    if (not current or sheds) and os.path.lexists(snapshot):
        if snapshot.is_symlink() or {p.name for p in snapshot.iterdir()} - data - control:
            raise ValueError("unexpected files in the snapshot directory")
        files += [(p, p.lstat().st_size) for p in sorted(snapshot.iterdir(), key=lambda p: p.name != "READY")
                  if not current or p.name in data]
    for p, size in files:
        if plain(p).st_size != size:
            raise ValueError(f"local file changed, nothing removed: {p.name}")
    if is_open([p for p, _ in files]):
        raise ValueError("a backup file is in use, nothing removed")
    if current and sheds:
        # First the record: Monitor must be able to start at any point from here.
        write_record(snapshot / OFFLOADED, {"format_version": 1, "snapshot_dir": pin,
                                            "manifest_sha256": digest(snapshot / "manifest.json")[1]}, snapshot.stat())
    for p, _ in files:
        p.unlink()
    if current:
        return sheds
    if snapshot.exists():
        snapshot.rmdir()
    (backup / f".pre-migrate-verification-{pin}.json").unlink(missing_ok=True)
    return True


def used_percent(path):
    s = os.statvfs(path)
    used = s.f_blocks - s.f_bfree
    return 100 * used / (used + s.f_bavail)


def observe(root, newest, since, now):
    """Record a stable release. `since`: start of the running container, or None."""
    _, d, _, _ = newest
    if (d / "stable.json").exists():
        return True
    if since is None:
        # A full disk must not stop the clean-up that follows.
        with contextlib.suppress(OSError):
            write_record(d / "unsettled.json", {"at": now})
        return False
    start = max(newest[0], since)
    if (d / "unsettled.json").exists():
        start = max(start, json.loads((d / "unsettled.json").read_text())["at"])
    if now - start < OBSERVE_SECONDS or (root / HOLD).exists():
        return False
    with contextlib.suppress(OSError):
        write_record(d / "stable.json", {"at": now})
    return True


def keeper(todo):
    """The first switch after the last stable version: its backup is that version's data."""
    stable = [i for i, r in enumerate(todo) if (r[1] / "stable.json").exists()]
    for _, d, _, members in todo[stable[-1] + 1:] if stable else todo:
        # A directory emptied earlier, by this job or by hand, protects nothing.
        if not (d / "retired.json").exists() and any(os.path.lexists(p) for _, p, _, _ in cold_files(d, members)):
            return d
    return None


def pending(d, members):
    """Not delivered yet, and there is still something here to deliver."""
    return not (d / RECORD).exists() and not (d / "retired.json").exists() and any(
        os.path.lexists(p) for _, p, _, _ in cold_files(d, members))


def undelivered(root):
    return [r for r in releases(root) if pending(r[1], r[3])]


def drop_orphans(root, backup, newest, is_open):
    """Remove snapshots left by releases that failed before they were recorded.

    Only complete snapshots older than that of the newest release, which the
    caller has found stable and delivered. A name found in any release's
    record, also an old hand-made one, is not an orphan.
    """
    pins = {json.loads(p.read_text())["snapshot_dir"] for p in backup.glob(".pre-migration-plan-*.json")}
    if len(pins) != 1:
        raise ValueError("Monitor's current snapshot is not clear, nothing removed")
    records = "".join(p.read_text() for p in root.glob("*/switched.json"))
    removed = []
    for d in sorted(backup.iterdir()):
        if (not re.fullmatch(SNAPSHOT, d.name) or d.name >= newest[2] or d.name in pins or d.name in records
                or d.is_symlink() or not (d / "READY").is_file()):
            continue
        files = sorted(d.iterdir(), key=lambda p: p.name != "READY")
        if {p.name for p in files} - {"monitor.db", "usage-facts.db", "READY", "manifest.json", OFFLOADED}:
            raise ValueError("unexpected files in the snapshot directory")
        for p in files:
            plain(p)
        if is_open(files):
            raise ValueError("a backup file is in use, nothing removed")
        for p in files:
            p.unlink()
        d.rmdir()
        (backup / f".pre-migrate-verification-{d.name}.json").unlink(missing_ok=True)
        removed.append(d.name)
    return removed


def check_receiver(state, ssh):
    """Keep a note for the host check while the short-term host lacks room."""
    note = state / "receiver.low"
    try:
        s = request(ssh, "space", stdin=subprocess.DEVNULL)
        room, need = int(s["room"]), int(s["need"])
    except ERRORS as e:
        print(f"short-term host space unknown: {e}", flush=True)
        return
    if room >= need:
        note.unlink(missing_ok=True)
    else:
        write_record(note, {"room": room, "need": need})
        print(f"short-term host is short of space: room={room} need={need}", flush=True)


def deliver_all(todo, backup, state, bucket, guard, ssh, now):
    for _, d, pin, members in todo:
        if not pending(d, members):
            continue
        sources = cold_files(d, members) + snapshot_files(backup, pin)
        with tempfile.TemporaryDirectory(dir=state, prefix="offload-run-") as temp:
            s3 = bucket(f"releases/{d.name}/{secrets.token_hex(12)}/")
            sha = deliver("release", d.name, sources, Path(temp), guard, ssh=ssh, s3=s3)
        write_record(d / RECORD, {"at": now(), "manifest_sha256": sha, "s3_prefix": s3.prefix})
        print(f"stored on both targets: {d.name}", flush=True)


def offload(root, backup, state, bucket, since, guard, *, ssh, is_open=opened, now=time.time,
            percent=None, may_deliver=True, healthy=lambda: False, sheds=lambda: False):
    """`since(candidate image)`: start time of a healthy Monitor running it, else None.

    `sheds()`: the running image starts without the files of its own snapshot.
    `healthy()`: Monitor is healthy on any image, e.g. after a rollback. An
    overdue backup is then delivered too, or it would stay here for good.
    """
    todo = releases(root)
    if not todo:
        return "nothing to do"
    newest, notes, failure = todo[-1], [], None
    started = since(json.loads((newest[1] / "baseline.json").read_text())["candidate"])
    stable = observe(root, newest, started, now())
    waiting = [r for r in todo if pending(r[1], r[3])]
    if waiting:
        verified = (backup / f".pre-migrate-verification-{newest[2]}.json").exists()
        if not may_deliver:
            notes.append("waiting: the daily backup window")
        elif verified and now() - newest[0] >= STABLE_SECONDS and (
                started is not None or now() - waiting[0][0] >= OVERDUE_SECONDS and healthy()):
            try:
                deliver_all(todo, backup, state, bucket, guard, ssh, now)
            except ERRORS as e:
                failure = e  # copies delivered earlier must still leave this disk
        elif now() - waiting[0][0] >= OVERDUE_SECONDS:
            failure = ValueError(f"release backup still not delivered: {waiting[0][1].name}")
        else:
            notes.append("waiting: the newest release is not settled yet")
    pressed = (percent or used_percent)(root) >= PRESSURE_PERCENT
    keep = None if stable else keeper(todo)
    if keep and pressed and (keep / RECORD).exists():
        # Still the way back: give it up only while the quick copy is really there.
        try:
            if keep.name in request(ssh, "bstatus release", stdin=subprocess.DEVNULL)["bundles"]:
                keep = None
        except ERRORS as e:
            notes.append(f"rollback copy kept, short-term host not confirmed: {e}")
    removed = []
    for _, d, pin, members in todo:
        if d == keep or not (d / RECORD).exists() or (d / "retired.json").exists():
            continue
        had = any(os.path.lexists(p) for _, p, _, _ in cold_files(d, members))
        if retire(d, pin, members, backup, is_open, stable and sheds()):
            write_record(d / "retired.json", {"at": now()})
            had = True
        if had:
            removed.append(d.name)
    if stable and (newest[1] / RECORD).exists():
        removed += drop_orphans(root, backup, newest, is_open)
    if failure:
        print("removed local copies: " + (", ".join(removed) or "none"), flush=True)
        raise failure
    if pressed:
        notes.append(f"disk at {PRESSURE_PERCENT}% or more")
    return "; ".join([*notes, "stable" if stable else "observing",
                      "removed local copies: " + (", ".join(removed) or "none")])


def unpack(bundle, output):
    manifest = json.loads((bundle / MANIFEST).read_text())
    names = {f + ".zst" for f in manifest["members"]}
    if {p.name for p in bundle.iterdir()} != {MANIFEST, *names}:
        raise ValueError("incomplete or unexpected bundle contents")
    output.mkdir(mode=0o700)
    for file, m in manifest["members"].items():
        if not re.fullmatch(NAME, file):
            raise ValueError("invalid member name")
        with (output / file).open("xb") as out:
            subprocess.run(["zstd", "-q", "-d", "-c", str(bundle / (file + ".zst"))], stdout=out, check=True)
        if digest(output / file) != (m["bytes"], m["sha256"]):
            raise ValueError(f"restored file does not match: {file}")
    return sorted(manifest["members"])


def leftover_set(backup, slot, now):
    """Newest hot set written after today's daily slot, e.g. Monitor's own catch-up.

    The daily job would only pick it up tomorrow. Before 08:00 UTC that job is
    due or running anyway, and an older set is not what it accepts as today's.
    """
    earliest = now.strftime("%Y%m%d-") + slot.replace(":", "") + "00"
    names = sorted(p.name for p in backup.glob("backup-set-*.json")
                   if re.fullmatch(r"backup-set-[0-9]{8}-[0-9]{6}\.[0-9]{9}\.json", p.name) and p.name[11:26] >= earliest)
    return names[-1] if now.hour >= 8 and names else None


def may_retry(state, name):
    """Count delivery starts per hot set: every attempt uploads a new S3 copy."""
    path = state / "hot-delivery.json"
    last = json.loads(path.read_text()) if path.exists() else {}
    tries = last["tries"] if last.get("set") == name else 0
    if tries >= HOT_TRIES:
        return False
    write_record(path, {"set": name, "tries": tries + 1})
    return True


def fetch(ssh, name, output, guard):
    """Bring one release backup back over the internal network, verified twice."""
    if not re.fullmatch(NAME, name):
        raise ValueError("invalid bundle name")
    raw = subprocess.run([*ssh, f"bget release {name} {MANIFEST}"], stdin=subprocess.DEVNULL, check=True, capture_output=True, timeout=60).stdout
    m = json.loads(raw)
    if (m["format"], m["kind"], m["name"]) != (1, "release", name) or not m["members"]:
        raise ValueError("manifest does not describe this bundle")
    guard(sum(f["bytes"] for f in m["members"].values()))
    output.mkdir(mode=0o700)
    for file, want in sorted(m["members"].items()):
        if not re.fullmatch(NAME, file):
            raise ValueError("invalid member name")
        # Decompress while receiving: the disk never holds a member twice.
        with (output / file).open("xb") as out:
            source = subprocess.Popen([*ssh, f"bget release {name} {file}.zst"], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE)
            z = subprocess.run(["zstd", "-q", "-d", "-c"], stdin=source.stdout, stdout=out, timeout=1800)
            source.stdout.close()
            if source.wait(timeout=60) or z.returncode:
                raise ValueError(f"transfer failed: {file}")
        if digest(output / file) != (want["bytes"], want["sha256"]):
            raise ValueError(f"fetched file does not match: {file}")
    return sorted(m["members"])


def run(config):
    cfg = json.loads(config.read_text())
    sys.path.insert(0, cfg["modules"])
    import monitor_offsite_host as host
    import monitor_release_routes as routes
    state, root = host.verified_state(Path(cfg["state"])), Path(cfg["releases"])

    def aws(*options):
        r = subprocess.run([cfg["aws"], "--no-cli-pager", "--cli-connect-timeout", "8", *options],
                           capture_output=True, text=True, timeout=900,
                           env={**os.environ, "AWS_PAGER": "", "AWS_MAX_ATTEMPTS": "2"})
        if r.returncode:
            m = re.search(r"An error occurred \(([A-Za-z0-9_.-]+)\)", r.stderr)
            raise ValueError(f"AWS {options[1]} rejected the request: {m[1] if m else r.returncode}")
        return r.stdout

    def since(image=None):
        info = routes.inspect("nexusapi-monitor")[0]
        s = info["State"]
        if image and info["Config"]["Image"] != image or s["Status"] != "running" or s["Health"]["Status"] != "healthy":
            return None
        return datetime.fromisoformat(s["StartedAt"][:19] + "+00:00").timestamp()

    # Compressing takes minutes; the daily job must find its lock free. Removing
    # delivered copies takes seconds and has to work at any time of the day.
    may_deliver = not 4 <= datetime.now(timezone.utc).hour < 8

    check_receiver(state, cfg["ssh"])

    # The daily job tries its lock only once. Never be the reason it fails.
    busy = subprocess.run(["systemctl", "show", "nexus-offsite-backup.service", "-p", "ActiveState", "--value"],
                          check=True, capture_output=True, text=True, timeout=10).stdout.strip()
    if busy not in ("inactive", "failed"):
        late = undelivered(root)
        if late and time.time() - late[0][0] >= STALLED_SECONDS:
            host.receipt(state, "release.failed")
            raise ValueError(f"release backup still not delivered: {late[0][1].name}")
        print("the daily backup is running; next pass will retry")
        return
    with (root / ".deployment.lock").open("r+b") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("a release or backup is running; next pass will retry")
            return
        try:
            held = host.exclusive(state)
            held.__enter__()
        except ValueError:
            print("a release or backup is running; next pass will retry")
            return
        try:
            backup, _ = routes.check(host.release_journal(state), *routes.inspect("nexusapi-monitor"))
            print(offload(root, backup, state, lambda p: Bucket(aws, cfg["bucket"], cfg["owner"], p), since,
                          lambda: host.guard_space(state, 1 << 30), ssh=cfg["ssh"], may_deliver=may_deliver,
                          healthy=lambda: since() is not None,
                          sheds=lambda: routes.inspect("nexusapi-monitor")[0]["Config"]["Labels"].get(LABEL) == "1"))
            # Giving way is no success: a reported failure stands until delivery.
            if not ((state / "release.failed").exists() and undelivered(root)):
                host.receipt(state, "release.ok")
                (state / "release.failed").unlink(missing_ok=True)
        except BaseException:
            host.receipt(state, "release.failed")
            raise
        finally:
            held.__exit__(None, None, None)
    # Both locks are free again; the daily job verifies, delivers and removes the set.
    left = leftover_set(backup, cfg.get("slot", "05:40"), datetime.now(timezone.utc))
    if left and not may_retry(state, left):
        host.receipt(state, "release.failed")
        raise ValueError(f"hot backup still not delivered after {HOT_TRIES} attempts")
    if left:
        subprocess.run(["systemctl", "start", "--no-block", "nexus-offsite-backup.service"], check=True, timeout=20)
        print("started delivery of a newer hot backup")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest="action", required=True)
    sub.add_parser("run").add_argument("--config", type=Path, required=True)
    sub.add_parser("list").add_argument("--config", type=Path, required=True)
    f = sub.add_parser("fetch")
    f.add_argument("name")
    f.add_argument("output", type=Path)
    f.add_argument("--config", type=Path, required=True)
    u = sub.add_parser("unpack")
    u.add_argument("bundle", type=Path)
    u.add_argument("output", type=Path)
    a = p.parse_args()
    os.umask(0o077)

    def stop(signum, _):
        raise Interrupted(f"interrupted by signal {signum}")
    signal.signal(signal.SIGTERM, stop)
    try:
        if a.action == "run":
            run(a.config)
        elif a.action == "list":
            print("\n".join(request(json.loads(a.config.read_text())["ssh"], "bstatus release", stdin=subprocess.DEVNULL)["bundles"]))
        elif a.action == "fetch":
            def guard(need):
                s = os.statvfs(a.output.parent)
                if (s.f_bavail - (s.f_blocks + 4) // 5) * s.f_frsize < need:
                    raise ValueError("not enough space below the 80% disk watermark")
            print("fetched and verified:", *fetch(json.loads(a.config.read_text())["ssh"], a.name, a.output, guard))
        else:
            print("restored and verified:", *unpack(a.bundle, a.output))
    except (*ERRORS, Interrupted) as e:
        p.exit(1, f"release backup failed: {e}\n")


if __name__ == "__main__":
    main()
