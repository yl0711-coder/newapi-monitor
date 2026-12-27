#!/usr/bin/env python3
"""Move Monitor release backups off the production host.

Each finished release leaves a cold backup and a pre-migration snapshot. This
job compresses them, stores them on the short-term host and in S3, and has both
verified. Local copies of a release are removed only when that is recorded AND
a newer finished release is stored the same way. The newest release always
stays local, so an immediate rollback never waits for a download.

  monitor_backup_bundle.py run --config FILE      one pass (from a timer)
  monitor_backup_bundle.py unpack BUNDLE OUTPUT   verify and restore a bundle
"""
import argparse
import base64
import contextlib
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
STABLE_SECONDS = 1800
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


def write_record(path, value):
    fd, temp = tempfile.mkstemp(dir=path.parent, prefix=".offload-")
    with os.fdopen(fd, "w") as f:
        json.dump(value, f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(temp, path)


def retire(d, pin, members, backup, is_open=opened):
    """Remove one release's local copies: exact recorded files only."""
    pins = [json.loads(p.read_text())["snapshot_dir"] for p in backup.glob(".pre-migration-plan-*.json")]
    if len(pins) != 1 or pins[0] == pin:
        raise ValueError("this snapshot is still Monitor's rollback point")
    files = [(p, size) for _, p, size, _ in cold_files(d, members) if os.path.lexists(p)]
    snapshot = backup / pin
    if os.path.lexists(snapshot):
        if snapshot.is_symlink() or {p.name for p in snapshot.iterdir()} - {"READY", "manifest.json", "monitor.db", "usage-facts.db"}:
            raise ValueError("unexpected files in the snapshot directory")
        files += [(p, p.lstat().st_size) for p in sorted(snapshot.iterdir(), key=lambda p: p.name != "READY")]
    for p, size in files:
        if plain(p).st_size != size:
            raise ValueError(f"local file changed, nothing removed: {p.name}")
    if is_open([p for p, _ in files]):
        raise ValueError("a backup file is in use, nothing removed")
    for p, _ in files:
        p.unlink()
    if snapshot.exists():
        snapshot.rmdir()
    (backup / f".pre-migrate-verification-{pin}.json").unlink(missing_ok=True)


def offload(root, backup, state, bucket, healthy, guard, *, ssh, is_open=opened, now=time.time):
    todo = releases(root)
    if not todo:
        return "nothing to do"
    newest = todo[-1]
    if not healthy() or now() - newest[0] < STABLE_SECONDS:
        return "waiting: the newest release is not settled yet"
    if not (backup / f".pre-migrate-verification-{newest[2]}.json").exists():
        return "waiting: Monitor has not verified the newest snapshot yet"
    for _, d, pin, members in todo:
        if (d / RECORD).exists() or (d / "retired.json").exists():
            continue
        cold = [f for f in cold_files(d, members)]
        if not any(os.path.lexists(p) for _, p, _, _ in cold):
            continue  # removed earlier by hand; there is nothing left to store
        sources = cold + snapshot_files(backup, pin)
        with tempfile.TemporaryDirectory(dir=state, prefix="offload-run-") as temp:
            s3 = bucket(f"releases/{d.name}/{secrets.token_hex(12)}/")
            sha = deliver("release", d.name, sources, Path(temp), guard, ssh=ssh, s3=s3)
        write_record(d / RECORD, {"at": now(), "manifest_sha256": sha, "s3_prefix": s3.prefix})
        print(f"stored on both targets: {d.name}", flush=True)
    if not (newest[1] / RECORD).exists():
        raise ValueError("the newest release is not stored; nothing removed")
    removed = []
    for _, d, pin, members in todo[:-1]:
        if (d / RECORD).exists() and not (d / "retired.json").exists():
            retire(d, pin, members, backup, is_open)
            write_record(d / "retired.json", {"at": now()})
            removed.append(d.name)
    return "removed local copies: " + (", ".join(removed) or "none")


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

    def healthy():
        info = routes.inspect("nexusapi-monitor")[0]["State"]
        return info["Status"] == "running" and info["Health"]["Status"] == "healthy"

    # The daily job tries its lock only once. Never be the reason it fails.
    busy = subprocess.run(["systemctl", "show", "nexus-offsite-backup.service", "-p", "ActiveState", "--value"],
                          check=True, capture_output=True, text=True, timeout=10).stdout.strip()
    if busy not in ("inactive", "failed"):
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
            print(offload(root, backup, state, lambda p: Bucket(aws, cfg["bucket"], cfg["owner"], p), healthy,
                          lambda: host.guard_space(state, 1 << 30), ssh=cfg["ssh"]))
            host.receipt(state, "release.ok")
            (state / "release.failed").unlink(missing_ok=True)
        except BaseException:
            host.receipt(state, "release.failed")
            raise
        finally:
            held.__exit__(None, None, None)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest="action", required=True)
    sub.add_parser("run").add_argument("--config", type=Path, required=True)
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
        else:
            print("restored and verified:", *unpack(a.bundle, a.output))
    except (*ERRORS, Interrupted) as e:
        p.exit(1, f"release backup failed: {e}\n")


if __name__ == "__main__":
    main()
