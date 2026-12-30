"""Bounded HK usage transport progress; contains no SDK or network clients."""
from contextlib import contextmanager
from dataclasses import asdict, dataclass
import fcntl
import json
import os
from pathlib import Path
import re
import stat
import tempfile
import time

WINDOW = 300
PAGE_SIZE = 500
MAX_PAGES = 24
MAX_WINDOWS = 4
RUN_SECONDS = 45
IO_RESERVE = 12


class StateError(ValueError):
    """Untrusted, incompatible or unbound progress; never auto-reset it."""


class RunDeadline(BaseException):
    """Escape SDK Exception retry handlers without marking an unacked page done."""


def unique_object(pairs):
    out = {}
    for key, value in pairs:
        if key in out:
            raise StateError("duplicate progress field")
        out[key] = value
    return out


@dataclass(frozen=True)
class Position:
    version: int
    binding: str
    window: int
    created_at: int
    source_id: int
    complete: bool

    @classmethod
    def fresh(cls, binding, start):
        return cls(1, binding, start, start, 0, False)


class Files:
    """Keep the legacy whole-window cursor and one atomic page journal.

    All writes require a nonblocking process lock. A durable complete journal
    precedes the parent cursor, making a crash between those writes recoverable.
    """

    def __init__(self, root, binding):
        self.root = Path(root).resolve()
        if self.root in map(Path, ("/", "/tmp", "/private/tmp", "/var", "/var/lib")):
            raise StateError("state directory is too broad")
        if not isinstance(binding, str) or not 1 <= len(binding) <= 128:
            raise StateError("invalid source binding")
        self.binding = binding
        self.parent = self.root / "next-window"
        self.journal = self.root / "page-progress.json"
        self._held = False

    @contextmanager
    def locked(self):
        if self._held:
            raise StateError("collector lock is already held")
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        if self.root.stat().st_mode & 0o022:
            raise StateError("state directory is writable by other users")
        fd = os.open(self.root / "run.lock", os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
        try:
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                raise StateError("unexpected lock file")
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self._held = True
            yield
        finally:
            self._held = False
            os.close(fd)

    def _small(self, path, limit):
        try:
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        except FileNotFoundError:
            return None
        try:
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                raise StateError("unexpected state file")
            raw = os.read(fd, limit + 1)
            if len(raw) > limit:
                raise StateError("oversized state file")
            return raw
        finally:
            os.close(fd)

    def _atomic(self, path, raw):
        if not self._held:
            raise StateError("state write requires the collector lock")
        if path.is_symlink():
            raise StateError("state target is a symlink")
        fd, temporary = tempfile.mkstemp(prefix=path.name + ".", suffix=".tmp", dir=self.root)
        try:
            with os.fdopen(fd, "wb") as stream:
                stream.write(raw)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, path)
            self._sync_directory()
        finally:
            try:
                os.unlink(temporary)
            except FileNotFoundError:
                pass

    def _sync_directory(self):
        fd = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def next_window(self):
        raw = self._small(self.parent, 32)
        if raw is None or not re.fullmatch(rb"[0-9]{1,12}\n?", raw):
            raise StateError("source is not initialized or cursor is invalid")
        value = int(raw)
        if value % WINDOW:
            raise StateError("unaligned source cursor")
        return value

    def _position(self, data):
        if not isinstance(data, dict) or set(data) != set(Position.__annotations__):
            raise StateError("unexpected progress fields")
        for key in ("version", "window", "created_at", "source_id"):
            if type(data[key]) is not int:
                raise StateError("invalid progress number")
        p = Position(**data)
        if (p.version != 1 or p.binding != self.binding or type(p.complete) is not bool
                or not 0 <= p.window <= 999999999600 or p.window % WINDOW
                or not p.window <= p.created_at < p.window + WINDOW
                or not 0 <= p.source_id <= 2**63 - 1
                or (p.source_id == 0 and p.created_at != p.window)):
            raise StateError("incompatible progress or source binding")
        return p

    def position(self, start):
        raw = self._small(self.journal, 2048)
        if raw is None:
            raise StateError("legacy cursor needs explicit binding adoption")
        p = self._position(json.loads(raw, object_pairs_hook=unique_object))
        if p.window == start:
            return p
        # The journal was durable before the parent moved. A crash can leave
        # that one completed journal in place, but no other mismatch is safe.
        if p.complete and p.window + WINDOW == start:
            return Position.fresh(self.binding, start)
        raise StateError("page journal and whole-window cursor disagree")

    def save_position(self, position):
        self._position(asdict(position))
        self._atomic(self.journal, json.dumps(asdict(position), sort_keys=True).encode() + b"\n")

    def finish(self, position):
        if not position.complete or self.next_window() != position.window:
            raise StateError("cannot commit an unconfirmed window")
        self.save_position(position)
        self._atomic(self.parent, (str(position.window + WINDOW) + "\n").encode())

    def initialize(self, start, now):
        if (type(start) is not int or start % WINDOW
                or not now - 86400 <= start <= (now - 120) // WINDOW * WINDOW):
            raise StateError("initial time must be a recent closed five-minute boundary")
        with self.locked():
            if self._small(self.parent, 32) is not None:
                raise StateError("source already has a cursor")
            if self._small(self.journal, 2048) is not None:
                # Retry only the exact half-written initialization, never an
                # unfinished transport whose parent was removed by an operator.
                if self.position(start) != Position.fresh(self.binding, start):
                    raise StateError("existing progress cannot be initialized")
            self.save_position(Position.fresh(self.binding, start))
            self._atomic(self.parent, (str(start) + "\n").encode())

    def adopt_legacy(self):
        with self.locked():
            start = self.next_window()
            if self._small(self.journal, 2048) is not None:
                self.position(start)
                return False
            self.save_position(Position.fresh(self.binding, start))
            return True


def validate_rows(rows, position):
    if not isinstance(rows, list) or len(rows) > PAGE_SIZE:
        raise StateError("invalid source page size")
    previous = (position.created_at, position.source_id)
    for row in rows:
        at, log_id = row["created_at"], row["id"]
        if (type(at) is not int or type(log_id) is not int
                or not position.window <= at < position.window + WINDOW
                or not 0 < log_id <= 2**63 - 1 or (at, log_id) <= previous
                or type(row["type"]) is not int or row["type"] not in (2, 6)):
            raise StateError("source page violates the keyset contract")
        previous = (at, log_id)
    return previous


def sync(state, read_page, send_page, *, now=time.time, clock=time.monotonic, deadline=None, partition=None,
         stop_at=None):
    """One bounded round; only successful sends can advance the page journal."""
    deadline = clock() + RUN_SECONDS if deadline is None else deadline
    closed_end = (int(now()) - 120) // WINDOW * WINDOW
    if stop_at is not None:
        if type(stop_at) is not int or stop_at <= 0 or stop_at % WINDOW:
            raise StateError("invalid exclusive transport stop")
        closed_end = min(closed_end, stop_at)
    report = {"windows": 0, "pages": 0, "rows": 0, "pending": False}
    with state.locked():
        start = state.next_window()
        p = state.position(start)
        for _ in range(MAX_WINDOWS):
            if start >= closed_end:
                return report
            for _ in range(MAX_PAGES):
                if clock() + IO_RESERVE >= deadline:
                    report["pending"] = True
                    return report
                if p.complete:
                    state.finish(p)
                    break
                rows = read_page(start, start + WINDOW, p.created_at, p.source_id, PAGE_SIZE)
                at, log_id = validate_rows(rows, p)
                report["pages"] += 1
                if rows:
                    # Validate every subgroup before the first send. Save each
                    # acknowledged subgroup, so a slow multi-group SQL page can
                    # still make durable progress within the same time budget.
                    groups = partition(rows) if partition is not None else [rows]
                    if (not isinstance(groups, list) or not groups
                            or any(not isinstance(group, list) or not group for group in groups)
                            or [row for group in groups for row in group] != rows):
                        raise StateError("partition must preserve the complete ordered page")
                    for index, group in enumerate(groups):
                        if clock() + IO_RESERVE >= deadline:
                            report["pending"] = True
                            return report
                        send_page(group)
                        report["rows"] += len(group)
                        at, log_id = group[-1]["created_at"], group[-1]["id"]
                        complete = len(rows) < PAGE_SIZE and index == len(groups) - 1
                        p = Position(1, state.binding, start, at, log_id, complete)
                        if p.complete:
                            state.finish(p)
                        else:
                            state.save_position(p)
                else:
                    p = Position(1, state.binding, start, at, log_id, True)
                    state.finish(p)
                if p.complete:
                    break
            else:
                # Do not guess EOF from a full last page or restart at the
                # parent window. The next round confirms the bounded tail.
                report["pending"] = True
                return report
            report["windows"] += 1
            start += WINDOW
            p = state.position(start)
        report["pending"] = start < closed_end
        return report
