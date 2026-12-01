"""Single-copy release window for Monitor (stage 2).

Division of work inside the outage window:

* The candidate Monitor owns the rollback point of the main and usage-facts
  stores. It takes one sequential, hashed byte copy under its own SQLite write
  gate (see monitor/startup_release_window.go). The controller therefore no
  longer cold-copies those two stores.
* The controller cold-copies only the remaining protected stores (evidence and
  monthly), with one read and one write per file, hashing while copying.
* Full SQLite integrity checks move out of the window: the live main/facts
  stores are quick_checked read-only *before* the stop while the old Monitor
  still serves, and the controller's own copies are quick_checked after the
  candidate's entry is restored.

The controller tells the candidate about this through a release window marker
in the migration backup directory. A missing or rejected marker makes the
candidate fall back to its original in-window checks, so the marker can only
speed a release up, never remove a backup.
"""
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import stat
import time
from contextlib import closing

MARKER = '.release-window.json'
PREFLIGHT = 'preflight-integrity.json'
APP_OWNED = 'app-owned-stores.json'
VERIFICATION = 'verification.json'
APP_STORE_ROLES = {'nexus_monitor.db': 'main', 'usage-facts.db': 'facts'}
COPY_CHUNK = 4 * 1024 * 1024


def _regular(path):
    info = os.lstat(path)
    if not stat.S_ISREG(info.st_mode) or Path(path).resolve(strict=True) != Path(path):
        raise ValueError('unsafe release input: ' + Path(path).name)
    return info


def app_owned_paths(c, mounts):
    """Live paths of the two stores whose rollback point the candidate owns."""
    out = {}
    for rel in c.PROTECTED.get('/data', ()):
        role = APP_STORE_ROLES.get(rel)
        if role:
            out[role] = Path(mounts['/data']) / rel
    if set(out) != {'main', 'facts'}:
        raise ValueError('protected /data set no longer contains both Monitor stores')
    return out


def quick_check_readonly(path, timeout=600):
    """Read-only quick_check of a live WAL store; safe while the writer runs."""
    uri = Path(path).as_uri() + '?mode=ro'
    with closing(sqlite3.connect(uri, uri=True, timeout=timeout)) as db:
        rows = db.execute('PRAGMA quick_check').fetchall()
    return rows == [('ok',)]


def preflight_integrity(c, mounts, *, clock=time.time, checker=quick_check_readonly):
    """Run before stopping the old Monitor. Not charged to the outage budget."""
    entries = []
    for role, path in app_owned_paths(c, mounts).items():
        info = _regular(path)
        started = clock()
        ok = checker(path)
        c.require(ok, role + ' live store failed read-only quick_check; do not stop the old Monitor')
        entries.append({'role': role, 'source_file': path.name, 'inode': info.st_ino,
                        'checked_at_unix': int(started), 'quick_check': 'ok',
                        'elapsed_seconds': round(clock() - started, 3)})
    c.write_new(Path(c.STAGE) / PREFLIGHT, json.dumps({'format_version': 1, 'stores': entries}) + '\n')
    c.emit('preflight_integrity_passed', stores=[e['role'] for e in entries],
           elapsed_seconds=round(sum(e['elapsed_seconds'] for e in entries), 3))
    return entries


def _atomic_write(path, data, owner):
    path = Path(path)
    tmp = path.with_name(path.name + '.tmp')
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
    try:
        os.write(fd, data)
        os.fsync(fd)
        if owner is not None:
            os.fchown(fd, *owner)
    finally:
        os.close(fd)
    os.replace(tmp, path)
    dfd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(dfd)
    finally:
        os.close(dfd)


def write_release_marker(c, mounts, *, clock=time.time):
    """After the stop: hand the preflight proof to the candidate.

    An inode that changed since the preflight is dropped from the proof (the
    candidate then quick_checks that store in-window) instead of failing.
    """
    doc = json.loads((Path(c.STAGE) / PREFLIGHT).read_text())
    c.require(doc.get('format_version') == 1, 'unexpected preflight integrity format')
    live = app_owned_paths(c, mounts)
    proven = []
    for entry in doc['stores']:
        path = live.get(entry['role'])
        if path is not None and _regular(path).st_ino == entry['inode']:
            proven.append({k: entry[k] for k in ('role', 'source_file', 'inode', 'checked_at_unix', 'quick_check')})
    backup = Path(mounts['/backup'])
    info = os.stat(backup)
    marker = {'format_version': 1, 'created_at_unix': int(clock()), 'force_fresh_snapshot': True,
              'preflight_integrity': proven}
    _atomic_write(backup / MARKER, (json.dumps(marker) + '\n').encode(), (info.st_uid, info.st_gid))
    c.emit('release_window_marker_written', proven_stores=[e['role'] for e in proven])
    return marker


def remove_release_marker(mounts):
    """Best effort; an unconsumed marker also expires inside the candidate."""
    try:
        os.unlink(Path(mounts['/backup']) / MARKER)
        return True
    except FileNotFoundError:
        return False


def _copy_hashed(src, dst):
    """One sequential read and one write; hash computed from the bytes copied."""
    before = _regular(src)
    h = hashlib.sha256()
    size = 0
    with open(src, 'rb') as fin:
        if os.fstat(fin.fileno()).st_ino != before.st_ino:
            raise ValueError('cold backup input replaced while opening')
        fd = os.open(dst, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, 'wb') as fout:
            while True:
                chunk = fin.read(COPY_CHUNK)
                if not chunk:
                    break
                h.update(chunk)
                fout.write(chunk)
                size += len(chunk)
            fout.flush()
            os.fsync(fout.fileno())
    after = os.lstat(src)
    if (after.st_ino, after.st_size, after.st_mtime_ns) != (before.st_ino, before.st_size, before.st_mtime_ns) \
            or size != before.st_size:
        raise ValueError('cold backup input changed during copy')
    return {'bytes': size, 'sha256': h.hexdigest()}


def cold_copy_files(c, mounts):
    """Replacement for the controller's cold copy (runs after the stop)."""
    dest = Path(c.STAGE) / 'cold-backup'
    dest.mkdir(mode=0o700)
    app_owned = {str(p) for p in app_owned_paths(c, mounts).values()}
    manifest, skipped = {}, []
    for base, files in c.PROTECTED.items():
        for rel in files:
            source = Path(mounts[base]) / rel
            if str(source) in app_owned:
                skipped.append(base.lstrip('/') + '/' + rel)
                continue
            target = dest / base.lstrip('/') / rel
            target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            for suffix in ('', '-wal', '-journal'):
                p, q = Path(str(source) + suffix), Path(str(target) + suffix)
                if suffix and (not os.path.lexists(p) or not os.stat(p).st_size):
                    continue
                manifest[str(q.relative_to(dest))] = _copy_hashed(p, q)
    c.write_new(dest / 'manifest.json', json.dumps(manifest, indent=2) + '\n')
    c.write_new(dest / APP_OWNED, json.dumps({'owner': 'candidate pre-migration snapshot',
                                              'stores': skipped}) + '\n')
    dfd = os.open(dest, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(dfd)
    finally:
        os.close(dfd)
    return manifest


def cold_copy_with_marker(c, mounts):
    """In-window entry point: marker first, then the remaining cold copies."""
    write_release_marker(c, mounts)
    return cold_copy_files(c, mounts)


def verify_cold_copy(c, *, checker=None):
    """After the candidate entry is restored: deep-check the controller copies.

    Failure does not roll the release back (live data is unaffected); it is
    reported so the operator can refresh the evidence/monthly backup.
    """
    dest = Path(c.STAGE) / 'cold-backup'
    manifest = json.loads((dest / 'manifest.json').read_text())
    results = {}
    for rel, want in manifest.items():
        if rel.endswith(('-wal', '-journal')):
            continue
        path = dest / rel
        got = hashlib.sha256()
        with open(path, 'rb') as f:
            for chunk in iter(lambda: f.read(COPY_CHUNK), b''):
                got.update(chunk)
        ok = got.hexdigest() == want['sha256']
        if ok:
            ok = (checker or _quick_check_copy)(path)
        results[rel] = 'passed' if ok else 'failed'
    passed = all(v == 'passed' for v in results.values())
    c.write_new(dest / VERIFICATION, json.dumps({'passed': passed, 'files': results}) + '\n')
    c.emit('cold_backup_verified' if passed else 'cold_backup_verification_failed', files=results)
    return passed


def _quick_check_copy(path):
    uri = Path(path).as_uri() + '?mode=ro&immutable=1'
    with closing(sqlite3.connect(uri, uri=True)) as db:
        return db.execute('PRAGMA quick_check').fetchall() == [('ok',)]
